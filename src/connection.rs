//! 网络连接层 - 处理 Frame 的读写
//!
//! # Connection 的作用
//!
//! Connection 是网络协议分层架构中的关键层：
//! - **应用层**：处理业务逻辑（如 Redis 命令解析执行）
//! - **协议层**：处理 Frame 的编解码（本模块）
//! - **传输层**：TCP 连接（由 Tokio 提供）
//!
//! Connection 位于协议层，负责：
//! 1. 将字节流解析为完整的 Frame（解码）
//! 2. 将 Frame 编码为字节流发送（编码）
//!
//! # 网络协议分层的思想
//!
//! 网络协议通常采用分层设计，每一层只关心自己的职责：
//! - 上层不需要知道数据是如何传输的
//! - 下层不需要知道数据的业务含义
//!
//! Connection 作为协议层，屏蔽了底层的 TCP 细节，向上层提供 Frame 级别的抽象。
//!
//! # 缓冲的重要性
//!
//! 直接对 TCP 流进行读写会产生大量系统调用，严重影响性能：
//! - **写缓冲**：累积多个小写入，批量发送（减少系统调用次数）
//! - **读缓冲**：从 TCP 读取的数据可能包含多个 Frame，需要缓冲等待完整帧
//!
//! 缓冲策略：
//! - 写入：先写入缓冲区，缓冲区满或主动 flush 时才真正发送
//! - 读取：持续读取到缓冲区，直到解析出完整的 Frame

use crate::frame::{self, Frame};

use bytes::{Buf, BytesMut};
use std::io::{self, Cursor};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;

/// 与远程对等节点发送和接收 `Frame` 值的连接结构。
///
/// 在实现网络协议时，协议上的消息通常由多个较小的消息（称为帧）组成。
/// Connection 的目的是在底层的 `TcpStream` 上读取和写入帧。
///
/// 为了读取帧，Connection 使用内部缓冲区，填充直到有足够的字节来创建完整的帧。
/// 一旦这种情况发生，Connection 就创建帧并将其返回给调用者。
///
/// 发送帧时，帧首先被编码到写缓冲区。然后写缓冲区的内容被写入到 socket。
#[derive(Debug)]
pub struct Connection {
    /// 带缓冲的 TCP 流
    ///
    /// # BufWriter 的作用
    ///
    /// BufWriter 提供了写级别的缓冲，减少系统调用次数：
    /// - **无缓冲**：每次 write 都直接调用操作系统的 write 系统调用
    /// - **有缓冲**：数据先写入 BufWriter 的内部缓冲区，缓冲区满或 flush 时才系统调用
    ///
    /// 性能对比（假设每次写入 10 字节）：
    /// - 无缓冲：1000 次写入 = 1000 次系统调用
    /// - 有缓冲（8KB）：1000 次写入 ≈ 1-2 次系统调用
    ///
    /// Tokio 提供的 BufWriter 实现满足我们的需求。
    stream: BufWriter<TcpStream>,

    /// 读取帧的缓冲区
    ///
    /// # BytesMut 的作用
    ///
    /// BytesMut 是一个可增长的字节缓冲区，提供：
    /// - **高效扩容**：内部使用引用计数，避免不必要的数据复制
    /// - **灵活操作**：支持 split、advance 等操作
    /// - **零拷贝**：可以通过 slice 创建新的 Bytes 而不复制数据
    ///
    /// 固定容量选择 4KB 的原因：
    /// - 适合大多数 Redis 命令的大小
    /// - 与典型内存页大小对齐（4KB）
    /// - 平衡内存使用和读取效率
    /// - 实际应用中可根据具体场景调整
    buffer: BytesMut,
}

impl Connection {
    /// 创建一个新的 `Connection`，由 `socket` 支持。初始化和读写缓冲区。
    ///
    /// # 参数选择依据
    ///
    /// `with_capacity(4 * 1024)` 选择 4KB 作为初始容量：
    /// - **内存效率**：不会占用过多内存
    /// - **读取效率**：足够容纳多个小型 Frame
    /// - **缺页中断**：4KB 是典型内存页大小，对齐后访问更高效
    ///
    /// 对于生产环境的 Redis 服务器，可能需要：
    /// - 根据平均命令大小动态调整
    /// - 设置最大容量限制防止内存膨胀
    pub fn new(socket: TcpStream) -> Connection {
        Connection {
            stream: BufWriter::new(socket),
            // 默认使用 4KB 的读缓冲区。对于 mini-redis 的使用场景，这已经足够。
            // 然而，实际应用需要根据具体使用场景调整这个值。
            // 很可能更大的读缓冲区效果会更好。
            buffer: BytesMut::with_capacity(4 * 1024),
        }
    }

    /// 从底层流读取单个 `Frame` 值。
    ///
    /// 该函数等待直到获取足够的数据来解析一个帧。帧被解析后，
    /// 读缓冲区中剩余的数据将保留给下一次 `read_frame` 调用。
    ///
    /// # 返回
    ///
    /// 成功时，返回接收到的帧。如果 `TcpStream` 以不破坏帧的方式关闭，
    /// 返回 `None`。否则，返回错误。
    ///
    /// # 读取流程
    ///
    /// 1. **尝试解析**：先检查缓冲区中是否已有完整的 Frame
    /// 2. **需要更多数据**：调用 `read_buf` 异步读取更多字节
    /// 3. **循环**：重复上述步骤直到解析出 Frame 或连接关闭
    ///
    /// # 连接关闭处理
    ///
    /// `read_buf` 返回 0 表示连接关闭（EOF）：
    /// - **缓冲区为空**：正常关闭，返回 `None`
    /// - **缓冲区非空**：数据不完整（半帧），返回错误
    ///
    /// 这种区分很重要：
    /// - 空缓冲区 = 对端正常关闭连接
    /// - 非空缓冲区 = 对端在发送过程中异常断开，数据可能损坏
    pub async fn read_frame(&mut self) -> crate::Result<Option<Frame>> {
        loop {
            // 尝试从缓冲数据中解析帧。如果已缓冲足够的数据，返回帧。
            if let Some(frame) = self.parse_frame()? {
                return Ok(Some(frame));
            }

            // 缓冲的数据不足以读取一个帧。尝试从 socket 读取更多数据。
            //
            // 成功时，返回字节数。`0` 表示 "流结束"。
            if 0 == self.stream.read_buf(&mut self.buffer).await? {
                // 远端关闭了连接。要执行干净的关闭，读缓冲区中应该没有数据。
                // 如果有数据，这意味着对端在发送帧时关闭了 socket。
                if self.buffer.is_empty() {
                    return Ok(None);
                } else {
                    return Err("connection reset by peer".into());
                }
            }
        }
    }

    /// 尝试从缓冲区解析帧。
    ///
    /// 如果缓冲区包含足够的数据，返回帧并从缓冲区中移除数据。
    /// 如果还没有缓冲足够的数据，返回 `Ok(None)`。
    /// 如果缓冲数据不代表有效的帧，返回 `Err`。
    ///
    /// # 解析流程
    ///
    /// 1. **预检查（Frame::check）**：
    ///    - 快速检查是否有足够数据解析完整帧
    ///    - 不分配内存，只移动 Cursor
    ///    - 比完整解析快得多
    ///
    /// 2. **使用 Cursor 作为视图**：
    ///    - Cursor 跟踪在缓冲区中的 "当前" 位置
    ///    - 实现了 `bytes` crate 的 `Buf` trait
    ///    - 提供许多有用的字节处理工具
    ///
    /// 3. **解析并清理**：
    ///    - 调用 Frame::parse 进行完整解析
    ///    - 使用 advance 丢弃已处理的数据
    ///    - 返回解析后的 Frame
    ///
    /// # Incomplete 错误的含义
    ///
    /// `Incomplete` 表示数据不足，需要等待更多数据：
    /// - 不是真正的错误，是预期的运行时条件
    /// - 返回 `Ok(None)` 让调用者继续读取
    /// - 避免返回 `Err` 导致连接断开
    fn parse_frame(&mut self) -> crate::Result<Option<Frame>> {
        use frame::Error::Incomplete;

        // Cursor 用于跟踪缓冲区中的 "当前" 位置。
        // Cursor 还实现了 `bytes` crate 的 `Buf`，
        // 提供了许多有用的字节处理工具。
        let mut buf = Cursor::new(&self.buffer[..]);

        // 第一步是检查是否已缓冲足够的数据来解析单个帧。
        // 这一步通常比完整解析帧快得多，
        // 让我们可以跳过分配数据结构来保存帧数据，除非我们知道已经接收到完整的帧。
        match Frame::check(&mut buf) {
            Ok(_) => {
                // `check` 函数会将光标前进到帧的末尾。
                // 由于在调用 `Frame::check` 之前光标位置设置为零，
                // 我们通过检查光标位置来获得帧的长度。
                let len = buf.position() as usize;

                // 在将光标传递给 `Frame::parse` 之前，将位置重置为零。
                buf.set_position(0);

                // 从缓冲区解析帧。这会分配必要的结构来表示帧并返回帧值。
                //
                // 如果编码的帧表示无效，则返回错误。这应该终止**当前**连接，
                // 但不应影响任何其他连接的客户端。
                let frame = Frame::parse(&mut buf)?;

                // 从读缓冲区中丢弃已解析的数据。
                //
                // 当在读取缓冲区上调用 `advance` 时，所有直到 `len` 的数据都会被丢弃。
                // 具体如何工作留给 `BytesMut`。这通常通过移动内部光标完成，
                // 但可能通过重新分配和复制数据完成。
                self.buffer.advance(len);

                // 将解析的帧返回给调用者。
                Ok(Some(frame))
            }
            // 读缓冲区中没有足够的数据来解析单个帧。
            // 我们必须等待从 socket 接收到更多数据。
            // 从这个 `match` 之后的语句将从 socket 读取。
            //
            // 我们不想从这里返回 `Err`，因为这个 "错误" 是一个预期的运行时条件。
            Err(Incomplete) => Ok(None),
            // 解析帧时遇到错误。连接现在处于无效状态。
            // 从这里返回 `Err` 将导致连接被关闭。
            Err(e) => Err(e.into()),
        }
    }

    /// 将单个 `Frame` 值写入底层流。
    ///
    /// `Frame` 值使用 `AsyncWrite` 提供的各种 `write_*` 函数写入 socket。
    /// 直接在 `TcpStream` 上调用这些函数**不推荐**，因为这会导致大量系统调用。
    /// 然而，在*缓冲*的写流上调用这些函数是可以的。
    /// 数据将写入缓冲区。一旦缓冲区满，它就会刷新到底层 socket。
    ///
    /// # Array 类型的特殊处理
    ///
    /// RESP 协议中，Array 是复合类型，需要特殊处理：
    /// - 写入类型标识符 `*` 和长度
    /// - 递归编码每个元素
    ///
    /// 其他类型都是原子类型，直接调用 write_value 编码。
    ///
    /// # 数据发送保证
    ///
    /// `flush` 确保所有缓冲的数据被实际发送到网络：
    /// - 前面的 write 操作只写入 BufWriter 的内部缓冲区
    /// - flush 将缓冲区剩余内容写入 socket
    /// - 对于响应式协议很重要，确保客户端能及时收到响应
    pub async fn write_frame(&mut self, frame: &Frame) -> io::Result<()> {
        // 数组通过编码每个条目来编码。所有其他帧类型被视为字面量。
        // 目前，mini-redis 还不能编码递归帧结构。详见下文。
        match frame {
            Frame::Array(val) => {
                // 编码帧类型前缀。对于数组，它是 `*`。
                self.stream.write_u8(b'*').await?;

                // 编码数组的长度。
                self.write_decimal(val.len() as u64).await?;

                // 迭代并编码数组中的每个条目。
                for entry in &**val {
                    self.write_value(entry).await?;
                }
            }
            // 帧类型是字面量。直接编码值。
            _ => self.write_value(frame).await?,
        }

        // 确保编码的帧被写入 socket。
        // 上面的调用是针对缓冲流和写入的。
        // 调用 `flush` 将缓冲区的剩余内容写入 socket。
        self.stream.flush().await
    }

    /// 将帧字面量写入流
    ///
    /// # RESP 协议编码
    ///
    /// Redis 序列化协议（RESP）的帧类型编码：
    ///
    /// | 类型     | 前缀 | 示例          |
    /// |----------|------|---------------|
    /// | Simple   | +    | +OK\r\n       |
    /// | Error    | -    | -ERR\r\n      |
    /// | Integer  | :    | :42\r\n       |
    /// | Bulk     | $    | $3\r\nabc\r\n |
    /// | Null     | $    | $-1\r\n       |
    /// | Array    | *    | *2\r\n...     |
    ///
    /// # \r\n 分隔符
    ///
    /// 每个 RESP 元素以 CRLF（\r\n）结尾：
    /// - \r = ASCII 13（回车）
    /// - \n = ASCII 10（换行）
    /// - 这是文本协议的常见约定
    ///
    /// # unreachable!() 的使用
    ///
    /// Array 分支使用 `unreachable!()`：
    /// - Array 类型已在 write_frame 中特殊处理
    /// - 不会调用 write_value 处理 Array
    /// - 如果到达这里，说明程序逻辑有 bug
    ///
    /// 这是 Rust 中处理 "不应该发生" 情况的惯用方式。
    async fn write_value(&mut self, frame: &Frame) -> io::Result<()> {
        match frame {
            Frame::Simple(val) => {
                self.stream.write_u8(b'+').await?;
                self.stream.write_all(val.as_bytes()).await?;
                self.stream.write_all(b"\r\n").await?;
            }
            Frame::Error(val) => {
                self.stream.write_u8(b'-').await?;
                self.stream.write_all(val.as_bytes()).await?;
                self.stream.write_all(b"\r\n").await?;
            }
            Frame::Integer(val) => {
                self.stream.write_u8(b':').await?;
                self.write_decimal(*val).await?;
            }
            Frame::Null => {
                self.stream.write_all(b"$-1\r\n").await?;
            }
            Frame::Bulk(val) => {
                let len = val.len();

                self.stream.write_u8(b'$').await?;
                self.write_decimal(len as u64).await?;
                self.stream.write_all(val).await?;
                self.stream.write_all(b"\r\n").await?;
            }
            // 从值内部编码 `Array` 不能使用递归策略。
            // 一般来说，async fn 不支持递归。
            // Mini-redis 还不需要编码嵌套数组，所以目前跳过。
            Frame::Array(_val) => unreachable!(),
        }

        Ok(())
    }

    /// 将十进制帧写入流
    ///
    /// # 栈上缓冲区 vs 堆分配
    ///
    /// 使用栈上数组 `[0u8; 20]` 而非堆分配（如 String）：
    ///
    /// **栈分配的优点**：
    /// - **零分配开销**：不需要调用内存分配器
    /// - **更好的缓存局部性**：数据在栈上，访问更快
    /// - **确定性性能**：没有堆分配的不确定性
    ///
    /// **固定大小 20 的合理性**：
    /// - u64 最大值为 18,446,744,073,709,551,615（20位数字）
    /// - 20 字节足以容纳任何 u64 值
    /// - 加上可能的负号（虽然这里用 u64）
    ///
    /// # Cursor 用于写入
    ///
    /// 使用 Cursor 包装栈数组的原因：
    /// - 实现 `Write` trait，可以用 `write!` 宏
    /// - 跟踪写入位置，知道实际写了多少字节
    /// - 安全地获取已写内容的引用
    async fn write_decimal(&mut self, val: u64) -> io::Result<()> {
        use std::io::Write;

        // 将值转换为字符串
        // 栈上缓冲区，避免堆分配
        let mut buf = [0u8; 20];
        let mut buf = Cursor::new(&mut buf[..]);
        write!(&mut buf, "{}", val)?;

        let pos = buf.position() as usize;
        self.stream.write_all(&buf.get_ref()[..pos]).await?;
        self.stream.write_all(b"\r\n").await?;

        Ok(())
    }
}
