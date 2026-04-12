use crate::cmd::{Parse, ParseError, Unknown};
use crate::{Command, Connection, Db, Frame, Shutdown};

use bytes::Bytes;
use std::pin::Pin;
use tokio::select;
use tokio::sync::broadcast;
use tokio_stream::{Stream, StreamExt, StreamMap};

// 【知识点：SUBSCRIBE命令 - 发布订阅模式的核心】
// SUBSCRIBE命令让客户端订阅一个或多个频道，开始接收该频道上的消息。
// 这是Redis发布/订阅(pub/sub)模式的消费端实现。
//
// 【发布订阅模式详解】
// 1. 发布者(Publisher)：使用PUBLISH命令向频道发送消息
// 2. 频道(Channel)：消息的分类标签，类似消息队列中的主题(topic)
// 3. 订阅者(Subscriber)：使用SUBSCRIBE命令监听频道，实时接收消息
//
// 【订阅状态的特殊性】
// 一旦客户端进入订阅状态，就不能再发送普通命令（除了以下命令）：
// - SUBSCRIBE：订阅更多频道
// - PSUBSCRIBE：按模式订阅
// - UNSUBSCRIBE：取消订阅
// - PUNSUBSCRIBE：按模式取消订阅
// - PING：测试连接
// - QUIT：断开连接
//
// 【消息推送机制】
// 订阅是"推"模式：服务器主动将消息推送给所有在线订阅者
// 如果订阅者离线，消息会丢失（Redis pub/sub不做消息持久化）

/// Subscribes the client to one or more channels.
///
/// Once the client enters the subscribed state, it is not supposed to issue any
/// other commands, except for additional SUBSCRIBE, PSUBSCRIBE, UNSUBSCRIBE,
/// PUNSUBSCRIBE, PING and QUIT commands.
#[derive(Debug)]
pub struct Subscribe {
    // 【知识点：Vec<String>存储频道列表】
    // 使用Vec因为客户端可以同时订阅多个频道
    // 例如：SUBSCRIBE channel1 channel2 channel3
    channels: Vec<String>,
}

// 【知识点：UNSUBSCRIBE命令为什么不能单独执行】
// UNSUBSCRIBE必须在订阅状态下才能执行，原因如下：
// 1. 状态依赖：取消订阅需要知道当前订阅了哪些频道
// 2. 协议限制：Redis协议规定只有处于订阅状态的客户端才能发送UNSUBSCRIBE
// 3. 生命周期：UNSUBSCRIBE的生命周期与SUBSCRIBE绑定
//
// 【无参数UNSUBSCRIBE的特殊含义】
// 当UNSUBSCRIBE不指定频道时，表示取消订阅所有频道
// 这会导致客户端退出订阅状态，可以重新发送普通命令

/// Unsubscribes the client from one or more channels.
///
/// When no channels are specified, the client is unsubscribed from all the
/// previously subscribed channels.
#[derive(Clone, Debug)]
pub struct Unsubscribe {
    channels: Vec<String>,
}

// 【知识点：Stream类型别名】
// Messages是一个复杂的类型别名，让我们分解它：
// - Pin<Box<...>>：固定类型的Box智能指针，用于异步流
// - dyn Stream<Item = Bytes> + Send：动态分发的Stream trait对象，要求线程安全
//
// 【为什么使用Pin<Box<dyn Stream>>？】
// 1. 使用async_stream!宏创建的流无法命名具体类型
// 2. Pin确保流在内存中位置固定（异步流的要求）
// 3. Box提供堆分配，允许返回 trait 对象
// 4. dyn Stream允许运行时多态，统一处理不同来源的消息流
//
// 【Stream vs Iterator】
// Iterator是拉取模式(pull)，Stream是异步推/拉混合模式
// Stream可以等待异步事件（如接收broadcast消息）

/// Stream of messages. The stream receives messages from the
/// `broadcast::Receiver`. We use `stream!` to create a `Stream` that consumes
/// messages. Because `stream!` values cannot be named, we box the stream using
/// a trait object.
type Messages = Pin<Box<dyn Stream<Item = Bytes> + Send>>;

impl Subscribe {
    /// Creates a new `Subscribe` command to listen on the specified channels.
    pub(crate) fn new(channels: Vec<String>) -> Subscribe {
        Subscribe { channels }
    }

    /// Parse a `Subscribe` instance from a received frame.
    ///
    /// The `Parse` argument provides a cursor-like API to read fields from the
    /// `Frame`. At this point, the entire frame has already been received from
    /// the socket.
    ///
    /// The `SUBSCRIBE` string has already been consumed.
    ///
    /// # Returns
    ///
    /// On success, the `Subscribe` value is returned. If the frame is
    /// malformed, `Err` is returned.
    ///
    /// # Format
    ///
    /// Expects an array frame containing two or more entries.
    ///
    /// ```text
    /// SUBSCRIBE channel [channel ...]
    /// ```
    pub(crate) fn parse_frames(parse: &mut Parse) -> crate::Result<Subscribe> {
        use ParseError::EndOfStream;

        // 【知识点：变长参数解析】
        // SUBSCRIBE命令支持订阅多个频道，参数数量>=1
        // 解析策略：先读取第一个频道（必须存在），然后循环读取剩余频道

        // 【步骤1：读取第一个频道（必需）】
        // 使用?操作符，如果解析失败会直接返回错误
        // 这确保了至少有一个频道被指定
        let mut channels = vec![parse.next_string()?];

        // 【步骤2：循环读取剩余频道（可选）】
        // 使用loop循环尝试读取更多频道名
        // 直到遇到EndOfStream表示帧已完全解析
        loop {
            match parse.next_string() {
                // 【成功读取到频道名】
                // 将字符串添加到频道列表中
                Ok(s) => channels.push(s),
                
                // 【知识点：EndOfStream】
                // 这表示帧中所有数据都已消耗完毕，是正常结束条件
                // 使用break退出循环
                Err(EndOfStream) => break,
                
                // 【其他错误】
                // 非EndOfStream的错误需要向上传播
                // 使用into()进行错误类型转换
                Err(err) => return Err(err.into()),
            }
        }

        Ok(Subscribe { channels })
    }

    /// Apply the `Subscribe` command to the specified `Db` instance.
    ///
    /// This function is the entry point and includes the initial list of
    /// channels to subscribe to. Additional `subscribe` and `unsubscribe`
    /// commands may be received from the client and the list of subscriptions
    /// are updated accordingly.
    ///
    /// [here]: https://redis.io/topics/pubsub
    pub(crate) async fn apply(
        mut self,
        db: &Db,
        dst: &mut Connection,
        shutdown: &mut Shutdown,
    ) -> crate::Result<()> {
        // 【知识点：StreamMap - 多路复用多个流】
        // StreamMap是tokio_stream提供的工具，可以合并多个Stream
        // 每个流都有一个键（这里是频道名），当任一流产生消息时，
        // StreamMap返回(键, 值)对，这样我们就能知道消息来自哪个频道
        //
        // 【使用场景】
        // 当客户端订阅了channel1、channel2、channel3三个频道时，
        // 我们需要同时监听这三个频道的消息，StreamMap让我们可以用
        // 一个统一的接口处理多个频道的消息
        let mut subscriptions = StreamMap::new();

        // 【知识点：主事件循环】
        // 使用loop创建无限循环，持续处理三种类型的事件：
        // 1. 收到订阅频道的消息
        // 2. 收到客户端的新命令（SUBSCRIBE/UNSUBSCRIBE）
        // 3. 收到服务器关闭信号
        loop {
            // 【知识点： drain方法】
            // self.channels.drain(..)清空channels向量并返回迭代器
            // 这样做的目的是：在循环中可能收到新的SUBSCRIBE命令，
            // 新的频道会被添加到self.channels中，我们在这里处理它们
            for channel_name in self.channels.drain(..) {
                subscribe_to_channel(channel_name, &mut subscriptions, db, dst).await?;
            }

            // 【知识点：tokio::select!宏】
            // select!宏同时等待多个异步操作，哪个先完成就执行哪个分支
            // 这实现了事件驱动的并发处理
            select! {
                // 【分支1：收到订阅频道的消息】
                // subscriptions.next()等待任一订阅频道有新消息
                // 返回Some((channel_name, msg))，其中channel_name是频道名
                Some((channel_name, msg)) = subscriptions.next() => {
                    // 构造消息帧并发送给客户端
                    dst.write_frame(&make_message_frame(channel_name, msg)).await?;
                }
                
                // 【分支2：收到客户端命令】
                // dst.read_frame()等待客户端发送新命令
                res = dst.read_frame() => {
                    let frame = match res? {
                        Some(frame) => frame,
                        // 【知识点：连接断开】
                        // None表示客户端断开连接，应该清理并退出
                        None => return Ok(())
                    };

                    // 【知识点：处理订阅状态下的命令】
                    // 在订阅状态下，只允许SUBSCRIBE/UNSUBSCRIBE/PING/QUIT
                    // 其他命令应该返回错误
                    handle_command(
                        frame,
                        &mut self.channels,
                        &mut subscriptions,
                        dst,
                    ).await?;
                }
                
                // 【分支3：服务器关闭】
                // shutdown.recv()等待服务器关闭信号
                // 收到信号后优雅地退出循环
                _ = shutdown.recv() => {
                    return Ok(());
                }
            };
        }
    }

    /// Converts the command into an equivalent `Frame`.
    ///
    /// This is called by the client when encoding a `Subscribe` command to send
    /// to the server.
    pub(crate) fn into_frame(self) -> Frame {
        // 【知识点：客户端编码】
        // 客户端使用此方法构造发送给服务器的SUBSCRIBE命令帧
        
        let mut frame = Frame::array();
        frame.push_bulk(Bytes::from("subscribe".as_bytes()));
        
        // 【知识点：遍历频道列表】
        // 将所有要订阅的频道添加到帧中
        for channel in self.channels {
            frame.push_bulk(Bytes::from(channel.into_bytes()));
        }
        
        frame
    }
}

// 【知识点：订阅单个频道的实现】
// 这是一个辅助函数，处理订阅单个频道的具体逻辑
async fn subscribe_to_channel(
    channel_name: String,
    subscriptions: &mut StreamMap<String, Messages>,
    db: &Db,
    dst: &mut Connection,
) -> crate::Result<()> {
    // 【步骤1：获取广播接收器】
    // db.subscribe返回一个broadcast::Receiver，用于接收该频道的消息
    let mut rx = db.subscribe(channel_name.clone());

    // 【步骤2：创建消息流】
    // 使用async_stream::stream!宏创建一个异步流
    // 这个流会不断从rx接收消息并产出(yield)
    let rx = Box::pin(async_stream::stream! {
        loop {
            match rx.recv().await {
                // 【成功收到消息】
                // yield关键字产出流中的一个元素
                Ok(msg) => yield msg,
                
                // 【知识点：Lagged错误】
                // 当消费者处理速度跟不上生产者时，会收到Lagged错误
                // 这意味着有些消息被丢弃了，我们只需继续接收新消息
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                
                // 【其他错误（如通道关闭）】
                // 终止流的生成
                Err(_) => break,
            }
        }
    });

    // 【步骤3：注册订阅】
    // 将新创建的流插入到StreamMap中，键为频道名
    subscriptions.insert(channel_name.clone(), rx);

    // 【步骤4：发送确认响应】
    // 构造订阅成功的响应帧，包含频道名和当前订阅数量
    let response = make_subscribe_frame(channel_name, subscriptions.len());
    dst.write_frame(&response).await?;

    Ok(())
}

/// Handle a command received while inside `Subscribe::apply`. Only subscribe
/// and unsubscribe commands are permitted in this context.
///
/// Any new subscriptions are appended to `subscribe_to` instead of modifying
/// `subscriptions`.
async fn handle_command(
    frame: Frame,
    subscribe_to: &mut Vec<String>,
    subscriptions: &mut StreamMap<String, Messages>,
    dst: &mut Connection,
) -> crate::Result<()> {
    // 【知识点：命令分发】
    // 将收到的帧解析为Command枚举，然后根据命令类型处理
    
    match Command::from_frame(frame)? {
        // 【处理SUBSCRIBE命令】
        // 将新订阅的频道添加到subscribe_to列表中
        // 这些频道会在外层循环中被处理（通过drain）
        Command::Subscribe(subscribe) => {
            subscribe_to.extend(subscribe.channels.into_iter());
        }
        
        // 【处理UNSUBSCRIBE命令】
        Command::Unsubscribe(mut unsubscribe) => {
            // 【知识点：无参数UNSUBSCRIBE】
            // 如果channels为空，表示取消订阅所有频道
            // 我们需要从subscriptions.keys()获取当前所有频道名
            if unsubscribe.channels.is_empty() {
                unsubscribe.channels = subscriptions
                    .keys()
                    .map(|channel_name| channel_name.to_string())
                    .collect();
            }

            // 【遍历取消订阅】
            // 从StreamMap中移除对应频道的流
            // 并发送取消订阅确认响应
            for channel_name in unsubscribe.channels {
                subscriptions.remove(&channel_name);

                let response = make_unsubscribe_frame(channel_name, subscriptions.len());
                dst.write_frame(&response).await?;
            }
        }
        
        // 【处理其他命令】
        // 在订阅状态下，其他命令都应该返回错误
        command => {
            let cmd = Unknown::new(command.get_name());
            cmd.apply(dst).await?;
        }
    }
    Ok(())
}

/// Creates the response to a subscribe request.
///
/// All of these functions take the `channel_name` as a `String` instead of
/// a `&str` since `Bytes::from` can reuse the allocation in the `String`, and
/// taking a `&str` would require copying the data. This allows the caller to
/// decide whether to clone the channel name or not.
fn make_subscribe_frame(channel_name: String, num_subs: usize) -> Frame {
    // 【知识点：订阅响应格式】
    // Redis SUBSCRIBE命令的响应是一个数组，包含：
    // 1. "subscribe"（字符串）
    // 2. 频道名（批量字符串）
    // 3. 当前订阅的频道总数（整数）
    
    let mut response = Frame::array();
    response.push_bulk(Bytes::from_static(b"subscribe"));
    response.push_bulk(Bytes::from(channel_name));
    response.push_int(num_subs as u64);
    response
}

/// Creates the response to an unsubcribe request.
fn make_unsubscribe_frame(channel_name: String, num_subs: usize) -> Frame {
    // 【知识点：取消订阅响应格式】
    // 与subscribe响应类似，但第一个元素是"unsubscribe"
    
    let mut response = Frame::array();
    response.push_bulk(Bytes::from_static(b"unsubscribe"));
    response.push_bulk(Bytes::from(channel_name));
    response.push_int(num_subs as u64);
    response
}

/// Creates a message informing the client about a new message on a channel that
/// the client subscribes to.
fn make_message_frame(channel_name: String, msg: Bytes) -> Frame {
    // 【知识点：消息推送格式】
    // 当有新消息到达时，服务器主动推送给客户端的格式：
    // 1. "message"（字符串，表示这是一条消息）
    // 2. 频道名（批量字符串）
    // 3. 消息内容（批量字符串）
    
    let mut response = Frame::array();
    response.push_bulk(Bytes::from_static(b"message"));
    response.push_bulk(Bytes::from(channel_name));
    response.push_bulk(msg);
    response
}

impl Unsubscribe {
    /// Create a new `Unsubscribe` command with the given `channels`.
    pub(crate) fn new(channels: &[String]) -> Unsubscribe {
        Unsubscribe {
            channels: channels.to_vec(),
        }
    }

    /// Parse an `Unsubscribe` instance from a received frame.
    ///
    /// The `Parse` argument provides a cursor-like API to read fields from the
    /// `Frame`. At this point, the entire frame has already been received from
    /// the socket.
    ///
    /// The `UNSUBSCRIBE` string has already been consumed.
    ///
    /// # Returns
    ///
    /// On success, the `Unsubscribe` value is returned. If the frame is
    /// malformed, `Err` is returned.
    ///
    /// # Format
    ///
    /// Expects an array frame containing at least one entry.
    ///
    /// ```text
    /// UNSUBSCRIBE [channel [channel ...]]
    /// ```
    pub(crate) fn parse_frames(parse: &mut Parse) -> Result<Unsubscribe, ParseError> {
        use ParseError::EndOfStream;

        // 【知识点：可选参数解析】
        // UNSUBSCRIBE的参数是可选的，所以初始化为空Vec
        // 如果没有参数，表示取消订阅所有频道
        let mut channels = vec![];

        // 循环解析频道名，直到帧结束
        loop {
            match parse.next_string() {
                Ok(s) => channels.push(s),
                Err(EndOfStream) => break,
                Err(err) => return Err(err),
            }
        }

        Ok(Unsubscribe { channels })
    }

    /// Converts the command into an equivalent `Frame`.
    ///
    /// This is called by the client when encoding an `Unsubscribe` command to
    /// send to the server.
    pub(crate) fn into_frame(self) -> Frame {
        // 【知识点：UNSUBSCRIBE编码】
        // 构造UNSUBSCRIBE命令帧，格式与SUBSCRIBE类似
        
        let mut frame = Frame::array();
        frame.push_bulk(Bytes::from("unsubscribe".as_bytes()));

        for channel in self.channels {
            frame.push_bulk(Bytes::from(channel.into_bytes()));
        }

        frame
    }
}
