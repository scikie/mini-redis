use crate::{Connection, Frame, Parse, ParseError};
use bytes::Bytes;
use tracing::{debug, instrument};

// 【知识点：PING命令】
// PING是Redis最简单的命令之一，用于测试服务器连接是否正常。
// 当不携带参数时，服务器返回"PONG"；携带参数时，服务器原样返回该参数。
// 这个命令常用于：
// 1. 检查连接是否仍然存活
// 2. 测量网络延迟（RTT）
// 3. 防止连接因空闲超时被关闭

/// Returns PONG if no argument is provided, otherwise
/// return a copy of the argument as a bulk.
///
/// This command is often used to test if a connection
/// is still alive, or to measure latency.
#[derive(Debug, Default)]
pub struct Ping {
    /// optional message to be returned
    /// 【知识点：Option<Bytes>】
    // 使用Option类型表示可选参数，
    // 当客户端发送"PING"时，msg为None；
    // 当客户端发送"PING hello"时，msg为Some(Bytes::from("hello"))
    msg: Option<Bytes>,
}

impl Ping {
    /// Create a new `Ping` command with optional `msg`.
    // 【知识点：构造函数】
    // 这是一个关联函数（associated function），用于创建Ping实例
    // 参数使用Option<Bytes>类型，允许调用者传递Some(msg)或None
    pub fn new(msg: Option<Bytes>) -> Ping {
        Ping { msg }
    }

    /// Parse a `Ping` instance from a received frame.
    ///
    /// The `Parse` argument provides a cursor-like API to read fields from the
    /// `Frame`. At this point, the entire frame has already been received from
    /// the socket.
    ///
    /// The `PING` string has already been consumed.
    ///
    /// # Returns
    ///
    /// Returns the `Ping` value on success. If the frame is malformed, `Err` is
    /// returned.
    ///
    /// # Format
    ///
    /// Expects an array frame containing `PING` and an optional message.
    ///
    /// ```text
    /// PING [message]
    /// ```
    pub(crate) fn parse_frames(parse: &mut Parse) -> crate::Result<Ping> {
        // 【知识点：解析逻辑】
        // parse.next_bytes()尝试从解析器中读取下一个字节块
        // 这里使用match处理三种情况：
        
        match parse.next_bytes() {
            // 【情况1：有参数】
            // 如果成功读取到字节数据，则创建一个带有消息的Ping命令
            Ok(msg) => Ok(Ping::new(Some(msg))),
            
            // 【情况2：无参数（正常结束）】
            // ParseError::EndOfStream表示帧中没有更多数据可读取
            // 这是正常情况，表示客户端只发送了"PING"没有附加消息
            // 使用Ping::default()创建一个无消息的Ping实例
            Err(ParseError::EndOfStream) => Ok(Ping::default()),
            
            // 【情况3：解析错误】
            // 其他类型的解析错误需要向上传播
            // 使用?操作符将ParseError转换为crate::Result中的错误类型
            Err(e) => Err(e.into()),
        }
    }

    /// Apply the `Ping` command and return the message.
    ///
    /// The response is written to `dst`. This is called by the server in order
    /// to execute a received command.
    #[instrument(skip(self, dst))]
    pub(crate) async fn apply(self, dst: &mut Connection) -> crate::Result<()> {
        // 【知识点：执行逻辑】
        // 根据Redis协议，PING命令的响应规则如下：
        // 1. 无参数时返回简单字符串"PONG"
        // 2. 有参数时返回该参数的批量字符串形式
        
        let response = match self.msg {
            // 【无参数情况】
            // Frame::Simple用于表示Redis简单字符串，以+开头
            // 例如：+PONG\r\n
            None => Frame::Simple("PONG".to_string()),
            
            // 【有参数情况】
            // Frame::Bulk用于表示批量字符串，以$开头
            // 例如：$5\r\nhello\r\n
            Some(msg) => Frame::Bulk(msg),
        };

        // 【日志记录】
        // 使用tracing库的debug!宏记录响应内容，便于调试
        debug!(?response);

        // 【知识点：写入响应】
        // 将响应帧写回客户端连接
        // write_frame是异步操作，使用await等待完成
        // ?操作符在发生错误时提前返回Err
        dst.write_frame(&response).await?;

        Ok(())
    }

    /// Converts the command into an equivalent `Frame`.
    ///
    /// This is called by the client when encoding a `Ping` command to send
    /// to the server.
    pub(crate) fn into_frame(self) -> Frame {
        // 【知识点：序列化】
        // into_frame方法用于将命令结构体转换为Redis协议帧
        // 这是客户端发送命令时使用的编码方法
        
        // 【创建数组帧】
        // Frame::array()创建一个数组类型的帧，用于存储命令及其参数
        // Redis协议中，客户端发送的命令通常以数组形式表示
        let mut frame = Frame::array();
        
        // 【知识点：Bytes转换】
        // Bytes::from("ping".as_bytes())将字符串字面量转换为Bytes类型
        // as_bytes()获取字符串的字节切片，Bytes::from进行零拷贝转换
        frame.push_bulk(Bytes::from("ping".as_bytes()));
        
        // 【添加可选参数】
        // 如果存在消息参数，将其添加到帧中
        if let Some(msg) = self.msg {
            frame.push_bulk(msg);
        }
        
        frame
    }
}
