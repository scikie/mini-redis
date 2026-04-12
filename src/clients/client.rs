//! Minimal Redis client implementation
//!
//! Provides an async connect and methods for issuing the supported commands.

// 【知识点：异步Redis客户端设计】
// 本模块实现了mini-redis的异步客户端，采用典型的请求-响应模式与服务器通信。
// 客户端通过TCP连接与服务器建立通信，使用Redis协议帧（Frame）进行数据交换。
//
// 【知识点：与服务器端的对应关系】
// 客户端的Connection与服务器的Handler形成对称结构：
// - 客户端发送命令帧，服务器Handler接收并处理
// - 服务器发送响应帧，客户端接收并解析
// 这种设计实现了Redis协议的端到端通信。

use crate::cmd::{Get, Ping, Publish, Set, Subscribe, Unsubscribe};
use crate::{Connection, Frame};

use async_stream::try_stream;
use bytes::Bytes;
use std::io::{Error, ErrorKind};
use std::time::Duration;
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio_stream::Stream;
use tracing::{debug, instrument};

/// Established connection with a Redis server.
///
/// Backed by a single `TcpStream`, `Client` provides basic network client
/// functionality (no pooling, retrying, ...). Connections are established using
/// the [`connect`](fn@connect) function.
///
/// Requests are issued using the various methods of `Client`.
pub struct Client {
    // 【知识点：Connection字段的作用】
    // connection字段封装了TCP连接，并提供Redis协议帧级别的操作。
    // 它内部使用缓冲的TcpStream，实现了Redis协议的编码器/解码器。
    //
    // 【知识点：与服务器Handler的对应关系】
    // 客户端的Connection与服务器端的Connection是镜像关系：
    // - 服务器Listener接收连接后创建Connection供Handler使用
    // - 客户端connect建立连接后创建Connection供Client使用
    // 两者都操作Frame级别的数据，隐藏字节级协议解析细节。

    /// The TCP connection decorated with the redis protocol encoder / decoder
    /// implemented using a buffered `TcpStream`.
    ///
    /// When `Listener` receives an inbound connection, the `TcpStream` is
    /// passed to `Connection::new`, which initializes the associated buffers.
    /// `Connection` allows the handler to operate at the "frame" level and keep
    /// the byte level protocol parsing details encapsulated in `Connection`.
    connection: Connection,
}

/// A client that has entered pub/sub mode.
///
/// Once clients subscribe to a channel, they may only perform pub/sub related
/// commands. The `Client` type is transitioned to a `Subscriber` type in order
/// to prevent non-pub/pub methods from being called.

// 【知识点：为什么需要单独的Subscriber类型】
// Subscriber是一个专门用于发布/订阅模式的客户端类型。
// 一旦客户端执行SUBSCRIBE命令，Redis协议限制该连接只能执行pub/sub相关命令。
// 使用独立的Subscriber类型可以在编译期防止误用，提供类型安全。
//
// 【知识点：状态转换（Client -> Subscriber）】
// 状态转换通过Client::subscribe()方法完成，该方法消耗self并返回Subscriber。
// 这种设计确保：
// 1. 转换后原Client实例不能再使用（防止混合使用常规命令和pub/sub命令）
// 2. 类型系统保证订阅后只能调用pub/sub相关方法
//
// 【知识点：订阅后的限制】
// 进入订阅模式后，连接只能执行以下命令：
// - SUBSCRIBE: 订阅更多频道
// - UNSUBSCRIBE: 取消订阅频道
// - 接收消息（被动，非命令形式）
// 任何其他命令都会导致协议错误。

pub struct Subscriber {
    /// The subscribed client.
    client: Client,

    /// The set of channels to which the `Subscriber` is currently subscribed.
    subscribed_channels: Vec<String>,
}

/// A message received on a subscribed channel.

// 【知识点：订阅消息的格式】
// 当订阅的频道收到消息时，服务器会发送一个数组帧，格式如下：
// ["message", channel_name, message_content]
// - 第一个元素是字符串"message"，表示消息类型
// - 第二个元素是频道名称
// - 第三个元素是消息内容
//
// 【知识点：pub字段的设计】
// Message结构体的字段都是pub的，因为：
// 1. 它是一个纯数据传输对象（DTO），只承载数据，没有行为
// 2. 字段组合是固定的，由服务器响应格式决定
// 3. 简化API使用，调用者可以直接访问channel和content

#[derive(Debug, Clone)]
pub struct Message {
    pub channel: String,
    pub content: Bytes,
}

impl Client {
    /// Establish a connection with the Redis server located at `addr`.
    ///
    /// `addr` may be any type that can be asynchronously converted to a
    /// `SocketAddr`. This includes `SocketAddr` and strings. The `ToSocketAddrs`
    /// trait is the Tokio version and not the `std` version.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use mini_redis::clients::Client;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let client = match Client::connect("localhost:6379").await {
    ///         Ok(client) => client,
    ///         Err(_) => panic!("failed to establish connection"),
    ///     };
    /// # drop(client);
    /// }
    /// ```
    ///

    // 【知识点：异步连接建立】
    // connect方法使用Tokio的异步TCP连接建立与Redis服务器的通信。
    // 流程：DNS解析 -> TCP三次握手 -> 创建Connection -> 返回Client
    //
    // 【知识点：ToSocketAddrs trait的灵活性】
    // 使用泛型参数T: ToSocketAddrs允许传入多种地址格式：
    // - 字符串："localhost:6379"、"127.0.0.1:6379"
    // - SocketAddr类型
    // - 实现了该trait的其他类型
    // 这是Tokio版本的trait（非std），支持异步DNS解析。
    //
    // 【知识点：示例代码说明】
    // 文档中的示例展示了基本用法：
    // 1. 使用字符串地址调用connect
    // 2. 使用.await等待异步操作完成
    // 3. 处理可能的连接错误
    // 注意：示例标记为no_run，表示文档测试时不会实际执行。

    pub async fn connect<T: ToSocketAddrs>(addr: T) -> crate::Result<Client> {
        // The `addr` argument is passed directly to `TcpStream::connect`. This
        // performs any asynchronous DNS lookup and attempts to establish the TCP
        // connection. An error at either step returns an error, which is then
        // bubbled up to the caller of `mini_redis` connect.
        let socket = TcpStream::connect(addr).await?;

        // Initialize the connection state. This allocates read/write buffers to
        // perform redis protocol frame parsing.
        let connection = Connection::new(socket);

        Ok(Client { connection })
    }

    /// Ping to the server.
    ///
    /// Returns PONG if no argument is provided, otherwise
    /// return a copy of the argument as a bulk.
    ///
    /// This command is often used to test if a connection
    /// is still alive, or to measure latency.
    ///
    /// # Examples
    ///
    /// Demonstrates basic usage.
    /// ```no_run
    /// use mini_redis::clients::Client;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mut client = Client::connect("localhost:6379").await.unwrap();
    ///
    ///     let pong = client.ping(None).await.unwrap();
    ///     assert_eq!(b"PONG", &pong[..]);
    /// }
    /// ```

    // 【知识点：PING命令的工作流程】
    // PING命令用于测试连接是否存活和测量延迟，工作流程：
    // 1. 创建Ping命令对象并转换为帧（Frame）
    // 2. 通过connection将帧写入TCP套接字
    // 3. 等待并读取服务器响应
    // 4. 将响应帧转换为Bytes返回
    //
    // 【知识点：请求-响应模式】
    // 这是Redis客户端的标准通信模式：
    // - 每个命令发送后必须等待响应
    // - 使用&mut self确保同一时刻只有一个未完成的请求
    // - 这种设计防止命令交错导致的协议混乱
    //
    // 【知识点：Frame转换】
    // Ping命令涉及两次Frame转换：
    // - 发送：Ping命令 -> Frame::Array（请求帧）
    // - 接收：Frame::Simple或Frame::Bulk -> Bytes（响应）
    // 使用into_frame()将命令序列化为帧，使用模式匹配反序列化响应。
    //
    // 【知识点：错误处理】
    // 使用?运算符传播错误，错误可能来自：
    // - 网络IO错误（write_frame/read_frame失败）
    // - 协议错误（收到非预期的帧类型，通过to_error转换）
    // - 服务器返回的错误帧

    #[instrument(skip(self))]
    pub async fn ping(&mut self, msg: Option<Bytes>) -> crate::Result<Bytes> {
        let frame = Ping::new(msg).into_frame();
        debug!(request = ?frame);
        self.connection.write_frame(&frame).await?;

        match self.read_response().await? {
            Frame::Simple(value) => Ok(value.into()),
            Frame::Bulk(value) => Ok(value),
            frame => Err(frame.to_error()),
        }
    }

    /// Get the value of key.
    ///
    /// If the key does not exist the special value `None` is returned.
    ///
    /// # Examples
    ///
    /// Demonstrates basic usage.
    ///
    /// ```no_run
    /// use mini_redis::clients::Client;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mut client = Client::connect("localhost:6379").await.unwrap();
    ///
    ///     let val = client.get("foo").await.unwrap();
    ///     println!("Got = {:?}", val);
    /// }
    /// ```

    // 【知识点：GET命令的工作流程】
    // GET命令用于获取指定键的值，工作流程：
    // 1. 创建Get命令对象（封装键名）
    // 2. 转换为协议帧并写入连接
    // 3. 等待服务器响应
    // 4. 根据响应帧类型返回对应的Option<Bytes>
    //
    // 【知识点：请求-响应模式】
    // 标准的Redis请求-响应流程：
    // - 构造命令 -> 转为帧 -> 写入连接 -> 等待响应 -> 解析响应
    // 所有命令方法遵循此模式，确保协议的一致性。
    //
    // 【知识点：Frame转换与映射】
    // GET命令的响应帧类型映射关系：
    // - Frame::Simple(字符串) -> Some(Bytes)（简单字符串值）
    // - Frame::Bulk(字节数组) -> Some(Bytes)（二进制安全值）
    // - Frame::Null -> None（键不存在）
    // - 其他帧类型 -> 错误（协议不匹配）
    // 这种映射处理Redis协议的各种响应情况。
    //
    // 【知识点：错误处理】
    // 多层错误传播机制：
    // - write_frame失败：IO错误（网络断开等）
    // - read_response失败：连接重置或协议错误
    // - 响应类型不匹配：通过to_error()转换为恰当的错误
    // 所有错误通过?运算符向上传播，调用者可统一处理。

    #[instrument(skip(self))]
    pub async fn get(&mut self, key: &str) -> crate::Result<Option<Bytes>> {
        // Create a `Get` command for the `key` and convert it to a frame.
        let frame = Get::new(key).into_frame();

        debug!(request = ?frame);

        // Write the frame to the socket. This writes the full frame to the
        // socket, waiting if necessary.
        self.connection.write_frame(&frame).await?;

        // Wait for the response from the server
        //
        // Both `Simple` and `Bulk` frames are accepted. `Null` represents the
        // key not being present and `None` is returned.
        match self.read_response().await? {
            Frame::Simple(value) => Ok(Some(value.into())),
            Frame::Bulk(value) => Ok(Some(value)),
            Frame::Null => Ok(None),
            frame => Err(frame.to_error()),
        }
    }

    /// Set `key` to hold the given `value`.
    ///
    /// The `value` is associated with `key` until it is overwritten by the next
    /// call to `set` or it is removed.
    ///
    /// If key already holds a value, it is overwritten. Any previous time to
    /// live associated with the key is discarded on successful SET operation.
    ///
    /// # Examples
    ///
    /// Demonstrates basic usage.
    ///
    /// ```no_run
    /// use mini_redis::clients::Client;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mut client = Client::connect("localhost:6379").await.unwrap();
    ///
    ///     client.set("foo", "bar".into()).await.unwrap();
    ///
    ///     // Getting the value immediately works
    ///     let val = client.get("foo").await.unwrap().unwrap();
    ///     assert_eq!(val, "bar");
    /// }
    /// ```

    // 【知识点：SET命令的工作流程】
    // SET命令用于设置键值对，工作流程：
    // 1. 创建Set命令对象（封装键、值、可选过期时间）
    // 2. 调用set_cmd核心方法执行命令
    // 3. 此方法不设置过期时间（expiration=None）
    //
    // 【知识点：代码复用设计】
    // set和set_expires共享set_cmd实现：
    // - set调用set_cmd时expiration=None
    // - set_expires调用set_cmd时传入Some(expiration)
    // 这种设计避免代码重复，同时提供清晰的API区分。

    #[instrument(skip(self))]
    pub async fn set(&mut self, key: &str, value: Bytes) -> crate::Result<()> {
        // Create a `Set` command and pass it to `set_cmd`. A separate method is
        // used to set a value with an expiration. The common parts of both
        // functions are implemented by `set_cmd`.
        self.set_cmd(Set::new(key, value, None)).await
    }

    /// Set `key` to hold the given `value`. The value expires after `expiration`
    ///
    /// The `value` is associated with `key` until one of the following:
    /// - it expires.
    /// - it is overwritten by the next call to `set`.
    /// - it is removed.
    ///
    /// If key already holds a value, it is overwritten. Any previous time to
    /// live associated with the key is discarded on a successful SET operation.
    ///
    /// # Examples
    ///
    /// Demonstrates basic usage. This example is not **guaranteed** to always
    /// work as it relies on time based logic and assumes the client and server
    /// stay relatively synchronized in time. The real world tends to not be so
    /// favorable.
    ///
    /// ```no_run
    /// use mini_redis::clients::Client;
    /// use tokio::time;
    /// use std::time::Duration;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let ttl = Duration::from_millis(500);
    ///     let mut client = Client::connect("localhost:6379").await.unwrap();
    ///
    ///     client.set_expires("foo", "bar".into(), ttl).await.unwrap();
    ///
    ///     // Getting the value immediately works
    ///     let val = client.get("foo").await.unwrap().unwrap();
    ///     assert_eq!(val, "bar");
    ///
    ///     // Wait for the TTL to expire
    ///     time::sleep(ttl).await;
    ///
    ///     let val = client.get("foo").await.unwrap();
    ///     assert!(val.is_some());
    /// }
    /// ```

    // 【知识点：SET with TTL的工作流程】
    // set_expires在set基础上增加了过期时间控制：
    // 1. 创建Set命令，传入Some(expiration)
    // 2. 复用set_cmd核心逻辑
    // 3. 服务器会自动在指定时间后删除该键
    //
    // 【知识点：Duration类型】
    // 使用std::time::Duration表示过期时间：
    // - 提供类型安全的时间值
    // - 支持各种时间单位转换
    // - 与Tokio的异步定时器兼容

    #[instrument(skip(self))]
    pub async fn set_expires(
        &mut self,
        key: &str,
        value: Bytes,
        expiration: Duration,
    ) -> crate::Result<()> {
        // Create a `Set` command and pass it to `set_cmd`. A separate method is
        // used to set a value with an expiration. The common parts of both
        // functions are implemented by `set_cmd`.
        self.set_cmd(Set::new(key, value, Some(expiration))).await
    }

    /// The core `SET` logic, used by both `set` and `set_expires.

    // 【知识点：核心命令逻辑的封装】
    // set_cmd提取了SET命令的公共逻辑：
    // 1. 命令对象转换为帧
    // 2. 写入连接
    // 3. 读取并验证响应
    // 这种内部方法封装避免了set和set_expires的代码重复。
    //
    // 【知识点：SET响应处理】
    // SET命令的成功响应是简单字符串"OK"：
    // - 匹配Frame::Simple("OK")表示成功，返回Ok(())
    // - 其他响应视为错误，通过to_error()转换
    // 这是Redis协议中SET命令的标准响应格式。

    async fn set_cmd(&mut self, cmd: Set) -> crate::Result<()> {
        // Convert the `Set` command into a frame
        let frame = cmd.into_frame();

        debug!(request = ?frame);

        // Write the frame to the socket. This writes the full frame to the
        // socket, waiting if necessary.
        self.connection.write_frame(&frame).await?;

        // Wait for the response from the server. On success, the server
        // responds simply with `OK`. Any other response indicates an error.
        match self.read_response().await? {
            Frame::Simple(response) if response == "OK" => Ok(()),
            frame => Err(frame.to_error()),
        }
    }

    /// Posts `message` to the given `channel`.
    ///
    /// Returns the number of subscribers currently listening on the channel.
    /// There is no guarantee that these subscribers receive the message as they
    /// may disconnect at any time.
    ///
    /// # Examples
    ///
    /// Demonstrates basic usage.
    ///
    /// ```no_run
    /// use mini_redis::clients::Client;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let mut client = Client::connect("localhost:6379").await.unwrap();
    ///
    ///     let val = client.publish("foo", "bar".into()).await.unwrap();
    ///     println!("Got = {:?}", val);
    /// }
    /// ```

    // 【知识点：PUBLISH命令的工作流程】
    // PUBLISH命令用于向指定频道发布消息，工作流程：
    // 1. 创建Publish命令对象（封装频道名和消息内容）
    // 2. 转换为帧并写入连接
    // 3. 读取服务器响应（订阅者数量）
    // 4. 返回u64类型的订阅者计数
    //
    // 【知识点：请求-响应模式】
    // 与其他命令相同的请求-响应模式：
    // - 命令构造 -> 帧转换 -> 写入 -> 等待响应 -> 解析
    // 返回的整数表示当前订阅该频道的客户端数量。
    //
    // 【知识点：Frame转换】
    // PUBLISH命令的响应类型映射：
    // - Frame::Integer(n) -> Ok(n)（成功，n为订阅者数量）
    // - 其他帧类型 -> 错误
    // 整数响应表示消息被投递给了多少个订阅者（不是实际接收数）。
    //
    // 【知识点：错误处理与限制】
    // - 网络错误通过?传播
    // - 非整数响应视为协议错误
    // - 注意：订阅者数量只表示发布时的计数，不保证都成功接收

    #[instrument(skip(self))]
    pub async fn publish(&mut self, channel: &str, message: Bytes) -> crate::Result<u64> {
        // Convert the `Publish` command into a frame
        let frame = Publish::new(channel, message).into_frame();

        debug!(request = ?frame);

        // Write the frame to the socket
        self.connection.write_frame(&frame).await?;

        // Read the response
        match self.read_response().await? {
            Frame::Integer(response) => Ok(response),
            frame => Err(frame.to_error()),
        }
    }

    /// Subscribes the client to the specified channels.
    ///
    /// Once a client issues a subscribe command, it may no longer issue any
    /// non-pub/sub commands. The function consumes `self` and returns a `Subscriber`.
    ///
    /// The `Subscriber` value is used to receive messages as well as manage the
    /// list of channels the client is subscribed to.

    // 【知识点：SUBSCRIBE命令的工作流程】
    // subscribe方法执行订阅并转换客户端状态：
    // 1. 调用subscribe_cmd发送SUBSCRIBE命令并等待确认
    // 2. 服务器返回订阅确认响应（每个频道一个）
    // 3. 将self包装为Subscriber返回
    // 成功后，连接进入pub/sub模式，只能执行pub/sub命令。
    //
    // 【知识点：状态转换的关键方法】
    // subscribe是实现Client -> Subscriber状态转换的核心方法：
    // - 参数self（不是&self）表示消耗所有权
    // - 返回Subscriber类型，包含原Client和频道列表
    // - 此后原Client实例不可用，类型系统强制执行状态限制
    //
    // 【知识点：为什么消耗self】
    // 使用self（而非&self或&mut self）的设计原因：
    // 1. 确保订阅后原Client不能再用于发送常规命令
    // 2. 编译器会阻止对原实例的任何后续使用
    // 3. 防止运行时协议违规（混合使用常规命令和pub/sub命令）
    // 这是Rust类型系统实现状态机的经典模式。
    //
    // 【知识点：确认响应的处理】
    // subscribe_cmd内部会处理服务器的确认响应：
    // - 对每个订阅的频道，服务器返回["subscribe", channel, count]数组
    // - 验证响应格式正确性
    // - 任何错误都会导致整个订阅失败
    // 这种设计确保订阅的原子性（全部成功或全部失败）。

    #[instrument(skip(self))]
    pub async fn subscribe(mut self, channels: Vec<String>) -> crate::Result<Subscriber> {
        // Issue the subscribe command to the server and wait for confirmation.
        // The client will then have been transitioned into the "subscriber"
        // state and may only issue pub/sub commands from that point on.
        self.subscribe_cmd(&channels).await?;

        // Return the `Subscriber` type
        Ok(Subscriber {
            client: self,
            subscribed_channels: channels,
        })
    }

    /// The core `SUBSCRIBE` logic, used by misc subscribe fns

    // 【知识点：SUBSCRIBE核心逻辑】
    // subscribe_cmd封装了订阅命令的公共逻辑：
    // 1. 创建Subscribe命令对象（封装频道列表）
    // 2. 转换为帧并写入连接
    // 3. 为每个频道读取并验证确认响应
    // 该方法被Client::subscribe和Subscriber::subscribe复用。
    //
    // 【知识点：批量订阅的确认处理】
    // 订阅多个频道时，服务器为每个频道返回独立确认：
    // - 响应格式：["subscribe", channel_name, subscription_count]
    // - 需要循环读取每个频道的确认
    // - 任何一个确认失败都会导致整个操作失败
    // 这种设计确保订阅的一致性和完整性。

    async fn subscribe_cmd(&mut self, channels: &[String]) -> crate::Result<()> {
        // Convert the `Subscribe` command into a frame
        let frame = Subscribe::new(channels.to_vec()).into_frame();

        debug!(request = ?frame);

        // Write the frame to the socket
        self.connection.write_frame(&frame).await?;

        // For each channel being subscribed to, the server responds with a
        // message confirming subscription to that channel.
        for channel in channels {
            // Read the response
            let response = self.read_response().await?;

            // Verify it is confirmation of subscription.
            match response {
                Frame::Array(ref frame) => match frame.as_slice() {
                    // The server responds with an array frame in the form of:
                    //
                    // ```
                    // [ "subscribe", channel, num-subscribed ]
                    // ```
                    //
                    // where channel is the name of the channel and
                    // num-subscribed is the number of channels that the client
                    // is currently subscribed to.
                    [subscribe, schannel, ..]
                        if *subscribe == "subscribe" && *schannel == channel => {}
                    _ => return Err(response.to_error()),
                },
                frame => return Err(frame.to_error()),
            };
        }

        Ok(())
    }

    /// Reads a response frame from the socket.
    ///
    /// If an `Error` frame is received, it is converted to `Err`.

    // 【知识点：统一响应读取方法】
    // read_response是所有命令方法共享的响应读取逻辑：
    // 1. 调用connection.read_frame()读取服务器响应
    // 2. 处理各种响应情况（成功帧、错误帧、连接关闭）
    // 3. 统一转换为Result<Frame>返回
    // 这种封装避免了每个命令方法重复处理响应逻辑。
    //
    // 【知识点：Frame::Error处理】
    // 服务器返回的错误帧需要特殊处理：
    // - Frame::Error(msg)转换为Err(msg.into())
    // - 这样调用者可以通过?运算符统一处理错误
    // - 其他成功帧直接返回Ok(frame)
    //
    // 【知识点：连接关闭的处理】
    // read_frame返回None表示服务器关闭了连接：
    // - 这在请求-响应模式下是异常情况
    // - 构造"connection reset by peer"错误
    // - 转换为crate::Result返回
    // 这种设计确保调用者能明确知道连接异常。

    async fn read_response(&mut self) -> crate::Result<Frame> {
        let response = self.connection.read_frame().await?;

        debug!(?response);

        match response {
            // Error frames are converted to `Err`
            Some(Frame::Error(msg)) => Err(msg.into()),
            Some(frame) => Ok(frame),
            None => {
                // Receiving `None` here indicates the server has closed the
                // connection without sending a frame. This is unexpected and is
                // represented as a "connection reset by peer" error.
                let err = Error::new(ErrorKind::ConnectionReset, "connection reset by server");

                Err(err.into())
            }
        }
    }
}

impl Subscriber {
    /// Returns the set of channels currently subscribed to.

    // 【知识点：获取已订阅频道列表】
    // get_subscribed方法返回当前订阅的所有频道：
    // - 返回&[String]切片，避免克隆
    // - 调用者可以查看但不能修改订阅列表
    // - 用于查询状态和调试

    pub fn get_subscribed(&self) -> &[String] {
        &self.subscribed_channels
    }

    /// Receive the next message published on a subscribed channel, waiting if
    /// necessary.
    ///
    /// `None` indicates the subscription has been terminated.

    // 【知识点：next_message消息接收】
    // next_message是Subscriber接收消息的核心方法：
    // 1. 异步等待并读取服务器发送的消息帧
    // 2. 解析消息帧格式并转换为Message结构体
    // 3. 返回None表示连接关闭（订阅终止）
    // 这是一个异步阻塞方法，直到有消息到达或连接关闭。
    //
    // 【知识点：消息帧格式解析】
    // 服务器发送的消息格式为数组帧：
    // ["message", channel_name, content]
    // - 第一个元素必须是"message"字符串
    // - 第二个元素是频道名称
    // - 第三个元素是消息内容（字节数组）
    // 任何格式不匹配都视为协议错误。
    //
    // 【知识点：错误处理】
    // 可能的错误情况：
    // - 网络IO错误（read_frame失败）
    // - 协议错误（帧格式不匹配）
    // - 非数组帧或格式错误的数组
    // 错误通过to_error()转换为标准错误类型。
    //
    // 【知识点：返回None的情况】
    // read_frame返回None表示：
    // - 服务器关闭了连接
    // - 订阅终止
    // - 这是正常结束信号，不是错误

    pub async fn next_message(&mut self) -> crate::Result<Option<Message>> {
        match self.client.connection.read_frame().await? {
            Some(mframe) => {
                debug!(?mframe);

                match mframe {
                    Frame::Array(ref frame) => match frame.as_slice() {
                        [message, channel, content] if *message == "message" => Ok(Some(Message {
                            channel: channel.to_string(),
                            content: Bytes::from(content.to_string()),
                        })),
                        _ => Err(mframe.to_error()),
                    },
                    frame => Err(frame.to_error()),
                }
            }
            None => Ok(None),
        }
    }

    /// Convert the subscriber into a `Stream` yielding new messages published
    /// on subscribed channels.
    ///
    /// `Subscriber` does not implement stream itself as doing so with safe code
    /// is non trivial. The usage of async/await would require a manual Stream
    /// implementation to use `unsafe` code. Instead, a conversion function is
    /// provided and the returned stream is implemented with the help of the
    /// `async-stream` crate.

    // 【知识点：into_stream流转换】
    // into_stream将Subscriber转换为Stream trait对象：
    // 1. 消耗self，获取所有权
    // 2. 使用async-stream crate的try_stream!宏
    // 3. 返回impl Stream<Item = crate::Result<Message>>
    // 这使得Subscriber可以与Tokio的流处理工具链集成。
    //
    // 【知识点：async-stream crate的使用】
    // async-stream提供了在稳定Rust中实现Stream的方式：
    // - try_stream!宏模拟异步生成器
    // - 使用yield关键字产生流元素
    // - 内部通过状态机实现，无需unsafe代码
    // 这是async/await与Stream trait之间的桥梁。
    //
    // 【知识点：为什么不直接实现Stream trait】
    // Subscriber不直接实现Stream的原因：
    // 1. 使用async/await实现Stream需要手动维护状态机
    // 2. 纯安全代码难以在poll_next中挂起异步操作
    // 3. async-stream宏简化了这一过程
    // 设计权衡：使用便利 vs trait实现纯度
    //
    // 【知识点：try_stream!宏的工作方式】
    // try_stream!宏内部展开为Stream实现：
    // - while let循环持续调用next_message()
    // - yield message将消息发送给流的消费者
    // - ?运算符传播错误，自动转换为Stream的Item类型
    // 消费者可以使用for await或StreamExt方法处理消息。

    pub fn into_stream(mut self) -> impl Stream<Item = crate::Result<Message>> {
        // Uses the `try_stream` macro from the `async-stream` crate. Generators
        // are not stable in Rust. The crate uses a macro to simulate generators
        // on top of async/await. There are limitations, so read the
        // documentation there.
        try_stream! {
            while let Some(message) = self.next_message().await? {
                yield message;
            }
        }
    }

    /// Subscribe to a list of new channels

    // 【知识点：动态订阅管理】
    // Subscriber的subscribe方法允许在已有订阅基础上添加新频道：
    // 1. 调用client.subscribe_cmd发送SUBSCRIBE命令
    // 2. 更新本地subscribed_channels列表
    // 3. 保持已有订阅不受影响
    // 这实现了Redis的动态订阅功能。
    //
    // 【知识点：订阅列表维护】
    // 本地维护subscribed_channels的原因：
    // - 跟踪当前订阅状态
    // - 支持get_subscribed查询
    // - 取消订阅时验证频道有效性
    // 使用Vec<String>存储，支持重复值（Redis允许重复订阅）

    #[instrument(skip(self))]
    pub async fn subscribe(&mut self, channels: &[String]) -> crate::Result<()> {
        // Issue the subscribe command
        self.client.subscribe_cmd(channels).await?;

        // Update the set of subscribed channels.
        self.subscribed_channels
            .extend(channels.iter().map(Clone::clone));

        Ok(())
    }

    /// Unsubscribe to a list of new channels

    // 【知识点：取消订阅的实现】
    // unsubscribe方法从订阅列表中移除指定频道：
    // 1. 创建Unsubscribe命令并发送
    // 2. 为每个取消的频道读取确认响应
    // 3. 更新本地subscribed_channels列表
    // 支持批量取消和全部取消（空切片）。
    //
    // 【知识点：订阅/取消订阅的管理】
    // 取消订阅的复杂情况处理：
    // - 空切片：取消所有订阅（Redis协议支持）
    // - 非空切片：仅取消指定的频道
    // - 需要验证服务器响应与本地状态一致
    // 这种设计确保客户端和服务器状态同步。
    //
    // 【知识点：响应验证逻辑】
    // unsubscribe的响应验证比subscribe更复杂：
    // 1. 响应格式：["unsubscribe", channel, remaining_count]
    // 2. 验证取消的频道确实在本地列表中
    // 3. 每个响应只应移除一个频道（防止服务器错误）
    // 这种严格验证确保状态一致性。
    //
    // 【知识点：空切片的特殊处理】
    // channels.is_empty()时的行为：
    // - Redis协议：空数组表示取消所有订阅
    // - 客户端：期望收到num = subscribed_channels.len()个响应
    // - 每个响应取消一个频道，直到列表为空
    // 这是Redis的"取消全部订阅"特性。

    #[instrument(skip(self))]
    pub async fn unsubscribe(&mut self, channels: &[String]) -> crate::Result<()> {
        let frame = Unsubscribe::new(channels).into_frame();

        debug!(request = ?frame);

        // Write the frame to the socket
        self.client.connection.write_frame(&frame).await?;

        // if the input channel list is empty, server acknowledges as unsubscribing
        // from all subscribed channels, so we assert that the unsubscribe list received
        // matches the client subscribed one
        let num = if channels.is_empty() {
            self.subscribed_channels.len()
        } else {
            channels.len()
        };

        // Read the response
        for _ in 0..num {
            let response = self.client.read_response().await?;

            match response {
                Frame::Array(ref frame) => match frame.as_slice() {
                    [unsubscribe, channel, ..] if *unsubscribe == "unsubscribe" => {
                        let len = self.subscribed_channels.len();

                        if len == 0 {
                            // There must be at least one channel
                            return Err(response.to_error());
                        }

                        // unsubscribed channel should exist in the subscribed list at this point
                        self.subscribed_channels.retain(|c| *channel != &c[..]);

                        // Only a single channel should be removed from the
                        // list of subscribed channels.
                        if self.subscribed_channels.len() != len - 1 {
                            return Err(response.to_error());
                        }
                    }
                    _ => return Err(response.to_error()),
                },
                frame => return Err(frame.to_error()),
            };
        }

        Ok(())
    }
}
