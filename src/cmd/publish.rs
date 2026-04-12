use crate::{Connection, Db, Frame, Parse};

use bytes::Bytes;

// 【知识点：PUBLISH命令 - 发布订阅模式】
// PUBLISH命令是Redis发布/订阅(pub/sub)模式的核心命令之一。
// 发布者(publisher)通过此命令将消息发送到指定频道(channel)，
// 所有订阅了该频道的订阅者(subscriber)都会收到这条消息。
//
// 【发布订阅模式特点】
// 1. 解耦：发布者不需要知道有哪些订阅者
// 2. 广播：一条消息可以被多个订阅者接收
// 3. 实时性：消息实时推送给所有在线订阅者
// 4. 无持久化：如果订阅者不在线，消息会丢失
//
// 【频道命名空间】
// 频道名称与键值对的命名空间完全独立
// 发布到"foo"频道与设置"foo"键没有任何关系

/// Posts a message to the given channel.
///
/// Send a message into a channel without any knowledge of individual consumers.
/// Consumers may subscribe to channels in order to receive the messages.
///
/// Channel names have no relation to the key-value namespace. Publishing on a
/// channel named "foo" has no relation to setting the "foo" key.
#[derive(Debug)]
pub struct Publish {
    /// Name of the channel on which the message should be published.
    /// 【知识点：频道名称】
    // 使用String存储频道名称，因为频道名必须是有效的UTF-8字符串
    channel: String,

    /// The message to publish.
    /// 【知识点：消息内容】
    // 使用Bytes存储消息内容，因为消息可以是任意二进制数据
    // Bytes类型提供了引用计数，可以零拷贝地共享数据
    message: Bytes,
}

impl Publish {
    /// Create a new `Publish` command which sends `message` on `channel`.
    // 【知识点：构造函数与泛型参数】
    // impl ToString是泛型参数的简写形式，表示任何可以转换为String的类型
    // 这允许调用者传递&str、String、&String等多种类型
    pub(crate) fn new(channel: impl ToString, message: Bytes) -> Publish {
        Publish {
            // to_string()将传入的类型转换为String
            channel: channel.to_string(),
            message,
        }
    }

    /// Parse a `Publish` instance from a received frame.
    ///
    /// The `Parse` argument provides a cursor-like API to read fields from the
    /// `Frame`. At this point, the entire frame has already been received from
    /// the socket.
    ///
    /// The `PUBLISH` string has already been consumed.
    ///
    /// # Returns
    ///
    /// On success, the `Publish` value is returned. If the frame is malformed,
    /// `Err` is returned.
    ///
    /// # Format
    ///
    /// Expects an array frame containing three entries.
    ///
    /// ```text
    /// PUBLISH channel message
    /// ```
    pub(crate) fn parse_frames(parse: &mut Parse) -> crate::Result<Publish> {
        // 【知识点：解析PUBLISH命令】
        // PUBLISH命令的格式为：PUBLISH channel message
        // 这是一个固定3个元素的数组帧
        
        // 【步骤1：解析频道名称】
        // next_string()确保下一个元素是有效的UTF-8字符串
        // 频道名必须是字符串类型
        let channel = parse.next_string()?;

        // 【步骤2：解析消息内容】
        // next_bytes()读取下一个元素作为字节数据
        // 消息可以是任意二进制数据，不限于UTF-8
        let message = parse.next_bytes()?;

        // 【创建命令实例】
        // 使用结构体初始化语法创建Publish实例
        Ok(Publish { channel, message })
    }

    /// Apply the `Publish` command to the specified `Db` instance.
    ///
    /// The response is written to `dst`. This is called by the server in order
    /// to execute a received command.
    pub(crate) async fn apply(self, db: &Db, dst: &mut Connection) -> crate::Result<()> {
        // 【知识点：发布消息的实现】
        // Db（数据库）结构体内部使用tokio::sync::broadcast来实现发布订阅
        // broadcast通道是一种多生产者、多消费者的广播通道
        
        // 【调用db.publish】
        // db.publish方法会将消息分发到指定的频道
        // 返回值num_subscribers是当前监听该频道的订阅者数量
        // 注意：这个数字只是一个"提示"，因为订阅者可能在消息到达前断开连接
        let num_subscribers = db.publish(&self.channel, self.message);

        // 【知识点：返回值语义】
        // Redis PUBLISH命令返回接收到消息的订阅者数量
        // 这个返回值可以帮助发布者了解消息的覆盖范围
        let response = Frame::Integer(num_subscribers as u64);

        // 【发送响应】
        // 将响应帧写回客户端
        dst.write_frame(&response).await?;

        Ok(())
    }

    /// Converts the command into an equivalent `Frame`.
    ///
    /// This is called by the client when encoding a `Publish` command to send
    /// to the server.
    pub(crate) fn into_frame(self) -> Frame {
        // 【知识点：序列化为Redis协议帧】
        // 客户端使用此方法将Publish命令编码为网络传输格式
        
        let mut frame = Frame::array();
        
        // 【添加命令名】
        // "publish"是小写形式，Redis命令不区分大小写
        frame.push_bulk(Bytes::from("publish".as_bytes()));
        
        // 【添加频道名】
        // into_bytes()将String转换为Bytes，转移所有权避免拷贝
        frame.push_bulk(Bytes::from(self.channel.into_bytes()));
        
        // 【添加消息内容】
        // message已经是Bytes类型，直接添加
        frame.push_bulk(self.message);

        frame
    }
}
