//! 提供表示 Redis 协议数据帧（Frame）的类型以及从字节数组解析帧的工具函数
//!
//! 【知识点：RESP协议】
//! RESP（REdis Serialization Protocol）是 Redis 的序列化协议，设计简单高效，适合快速解析。
//! 它是一种文本协议，以行的形式传输数据，使用 \r\n（CRLF）作为行结束符。
//!
//! RESP 协议支持五种基本数据类型：
//! 1. Simple Strings（简单字符串）：以 '+' 开头，例如 "+OK\r\n"
//!    - 用于发送状态信息，如操作成功
//! 2. Errors（错误）：以 '-' 开头，例如 "-ERR unknown command\r\n"
//!    - 用于返回错误信息
//! 3. Integers（整数）：以 ':' 开头，例如 ":42\r\n"
//!    - 用于返回计数、布尔值（0/1）等
//! 4. Bulk Strings（批量字符串）：以 '$' 开头，例如 "$6\r\nfoobar\r\n"
//!    - 长度前缀的字符串，可以包含二进制数据
//!    - 支持空字符串（$0\r\n\r\n）和 Null（$-1\r\n）
//! 5. Arrays（数组）：以 '*' 开头，例如 "*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"
//!    - 用于发送命令和批量数据
//!    - 元素可以是任意类型，支持嵌套
//!
//! 【知识点：为什么需要 Frame 作为中间表示】
//! Frame 是 RESP 协议数据的内存表示，将字节流解析为结构化的 Rust 类型。
//! 这种中间表示的优势：
//! 1. 类型安全：使用枚举区分不同类型的数据，编译时检查
//! 2. 零拷贝：Bulk 类型使用 Bytes 类型避免不必要的数据复制
//! 3. 统一接口：所有 RESP 数据类型都统一到 Frame 枚举中处理
//! 4. 递归结构：Array 类型可以包含其他 Frame，表示嵌套结构

use bytes::{Buf, Bytes};
use std::convert::TryInto;
use std::fmt;
use std::io::Cursor;
use std::num::TryFromIntError;
use std::string::FromUtf8Error;

/// 【知识点：Frame 枚举 - RESP 协议的 Rust 表示】
/// Frame 是 RESP 协议数据在内存中的表示形式，每个变体对应 RESP 的一种数据类型：
///
/// | Frame 变体    | RESP 类型      | 示例                       |
/// |---------------|---------------|---------------------------|
/// | Simple        | Simple String | +OK\r\n                   |
/// | Error         | Error         | -ERR unknown command\r\n  |
/// | Integer       | Integer       | :42\r\n                   |
/// | Bulk          | Bulk String   | $6\r\nfoobar\r\n          |
/// | Null          | Null Bulk     | $-1\r\n                   |
/// | Array         | Array         | *2\r\n...                 |
///
/// 【知识点：为什么使用 Bytes 而不是 Vec<u8>】
/// Bytes 是 bytes crate 提供的引用计数的不可变字节序列，相比 Vec<u8> 的优势：
/// 1. 零拷贝：克隆时只增加引用计数，不复制数据
/// 2. 线程安全：可以安全地在多个线程间共享
/// 3. 切片友好：可以轻松创建子切片而不复制数据
/// 4. 适合网络编程：减少数据复制，提高性能
#[derive(Clone, Debug)]
pub enum Frame {
    /// 简单字符串，对应 RESP 的 Simple Strings（+）
    /// 通常用于返回状态信息，如 "OK"
    Simple(String),

    /// 错误信息，对应 RESP 的 Errors（-）
    /// 包含错误描述字符串
    Error(String),

    /// 整数，对应 RESP 的 Integers（:）
    /// 用于计数、布尔值等
    Integer(u64),

    /// 批量字符串，对应 RESP 的 Bulk Strings（$）
    /// 使用 Bytes 实现零拷贝，可以包含任意二进制数据
    Bulk(Bytes),

    /// 空值，对应 RESP 的 Null Bulk String（$-1）
    /// 表示不存在的键或 nil 值
    Null,

    /// 数组，对应 RESP 的 Arrays（*）
    /// 可以包含任意类型的 Frame，支持嵌套，用于表示 Redis 命令等
    Array(Vec<Frame>),
}

/// 【知识点：解析错误类型】
/// Error 枚举定义了解析 Frame 时可能遇到的错误：
///
/// 1. Incomplete - 数据不完整
///    - 原因：网络数据是流式到达的，可能出现"半包"情况
///    - 处理：等待更多数据到达后重试
///    - 这是正常的网络现象，不是真正的错误
///
/// 2. Other - 其他协议错误
///    - 原因：格式错误、无效的帧类型、UTF-8 解码失败等
///    - 处理：通常是协议错误或恶意数据，需要断开连接
#[derive(Debug)]
pub enum Error {
    /// 数据不足以解析完整的消息，需要等待更多数据
    Incomplete,

    /// 消息编码无效，协议错误
    Other(crate::Error),
}

impl Frame {
    /// 【知识点：辅助构造函数】
    /// 创建一个空的数组帧，用于构建命令参数列表
    /// 例如构建 SET key value 命令：
    ///   let mut frame = Frame::array();
    ///   frame.push_bulk(Bytes::from_static(b"SET"));
    ///   frame.push_bulk(Bytes::from_static(b"key"));
    ///   frame.push_bulk(Bytes::from_static(b"value"));
    pub(crate) fn array() -> Frame {
        Frame::Array(vec![])
    }

    /// 【知识点：构建 Array 帧的辅助方法】
    /// 向数组帧中追加一个 Bulk 类型的元素
    ///
    /// 【知识点：为什么使用 panic 而不是返回 Result】
    /// 1. 这是编程错误：只有在错误地调用 push_bulk 才会 panic
    /// 2. 内部使用：这是 crate 内部方法，调用方应该确保类型正确
    /// 3. 快速失败：在开发阶段尽早暴露问题
    /// 4. 简化 API：返回 Result 会增加调用方的处理负担
    ///
    /// # Panics
    /// 如果 self 不是 Array 类型会 panic
    pub(crate) fn push_bulk(&mut self, bytes: Bytes) {
        match self {
            Frame::Array(vec) => {
                vec.push(Frame::Bulk(bytes));
            }
            _ => panic!("not an array frame"),
        }
    }

    /// 【知识点：构建 Array 帧的辅助方法】
    /// 向数组帧中追加一个 Integer 类型的元素
    ///
    /// # Panics
    /// 如果 self 不是 Array 类型会 panic
    pub(crate) fn push_int(&mut self, value: u64) {
        match self {
            Frame::Array(vec) => {
                vec.push(Frame::Integer(value));
            }
            _ => panic!("not an array frame"),
        }
    }

    /// 【知识点：协议解析的基本模式 - 先检查再解析】
    /// 检查是否能从 src 中解析出完整的消息
    ///
    /// 【知识点：预检查的目的】
    /// 1. 非阻塞检查：不分配内存，只验证数据格式
    /// 2. 零拷贝：不移动或复制数据，只读取 Cursor
    /// 3. 决定策略：返回 Incomplete 表示需要等待更多数据
    ///
    /// 【知识点：RESP 类型字节识别】
    /// 第一字节决定帧类型：
    /// - '+' : Simple String
    /// - '-' : Error
    /// - ':' : Integer
    /// - '$' : Bulk String
    /// - '*' : Array
    ///
    /// 【知识点：递归检查数组帧】
    /// 数组类型递归检查每个元素，确保嵌套结构完整
    pub fn check(src: &mut Cursor<&[u8]>) -> Result<(), Error> {
        match get_u8(src)? {
            b'+' => {
                // 简单字符串：查找直到 \r\n
                get_line(src)?;
                Ok(())
            }
            b'-' => {
                // 错误信息：与简单字符串格式相同
                get_line(src)?;
                Ok(())
            }
            b':' => {
                // 整数：读取数字直到 \r\n
                let _ = get_decimal(src)?;
                Ok(())
            }
            b'$' => {
                // 批量字符串
                if b'-' == peek_u8(src)? {
                    // 空值：格式为 "-1\r\n"
                    skip(src, 4)
                } else {
                    // 普通批量字符串
                    let len: usize = get_decimal(src)?.try_into()?;
                    // 跳过指定字节数 + \r\n
                    skip(src, len + 2)
                }
            }
            b'*' => {
                // 数组：递归检查每个元素
                let len = get_decimal(src)?;
                for _ in 0..len {
                    Frame::check(src)?;
                }
                Ok(())
            }
            actual => Err(format!("protocol error; invalid frame type byte `{}`", actual).into()),
        }
    }

    /// 【知识点：parse 方法 - 实际解析逻辑】
    /// 从字节流解析 Frame，假设数据已经通过 check 验证
    ///
    /// 【知识点：check 与 parse 的关系】
    /// 1. 先调用 check 确保数据完整
    /// 2. 再调用 parse 实际构建 Frame
    /// 3. check 不分配内存，parse 负责分配和构造
    /// 4. 分离允许非阻塞 I/O：可以安全地等待数据
    ///
    /// 【知识点：每种帧类型的解析过程】
    /// - Simple/Error: 读取整行，转换为字符串
    /// - Integer: 读取数字，转换为 u64
    /// - Bulk: 读取长度，然后读取指定字节数，使用 Bytes::copy_from_slice
    /// - Null: 读取 "-1\r\n"
    /// - Array: 递归解析每个元素
    pub fn parse(src: &mut Cursor<&[u8]>) -> Result<Frame, Error> {
        match get_u8(src)? {
            b'+' => {
                // 解析简单字符串
                let line = get_line(src)?.to_vec();
                let string = String::from_utf8(line)?;
                Ok(Frame::Simple(string))
            }
            b'-' => {
                // 解析错误信息
                let line = get_line(src)?.to_vec();
                let string = String::from_utf8(line)?;
                Ok(Frame::Error(string))
            }
            b':' => {
                // 解析整数
                let len = get_decimal(src)?;
                Ok(Frame::Integer(len))
            }
            b'$' => {
                if b'-' == peek_u8(src)? {
                    // 解析空值
                    let line = get_line(src)?;
                    if line != b"-1" {
                        return Err("protocol error; invalid frame format".into());
                    }
                    Ok(Frame::Null)
                } else {
                    // 解析批量字符串
                    let len = get_decimal(src)?.try_into()?;
                    let n = len + 2;

                    if src.remaining() < n {
                        return Err(Error::Incomplete);
                    }

                    // 【知识点：Bytes 和零拷贝】
                    // Bytes::copy_from_slice 创建引用计数的字节序列
                    // 只复制一次数据，后续克隆只是增加引用计数
                    let data = Bytes::copy_from_slice(&src.chunk()[..len]);

                    // 跳过已读取的数据和 \r\n
                    skip(src, n)?;

                    Ok(Frame::Bulk(data))
                }
            }
            b'*' => {
                // 【知识点：递归数据结构处理】
                // 递归解析数组的每个元素
                let len = get_decimal(src)?.try_into()?;
                let mut out = Vec::with_capacity(len);

                for _ in 0..len {
                    out.push(Frame::parse(src)?);
                }

                Ok(Frame::Array(out))
            }
            _ => unimplemented!(),
        }
    }

    /// 【知识点：转换为通用错误】
    /// 当收到的帧类型与预期不符时使用
    /// 例如期望 Simple 字符串却收到 Error
    pub(crate) fn to_error(&self) -> crate::Error {
        format!("unexpected frame: {}", self).into()
    }
}

/// 【知识点：PartialEq<&str> 实现】
/// 为什么实现这个 trait？
/// 1. 方便命令比较：Redis 命令名通常是字符串，可以直接比较
/// 2. 类型灵活：允许 Frame 与字符串字面量比较
/// 3. 简化代码：if frame == "GET" 比模式匹配更简洁
///
/// 注意：只有 Simple 和 Bulk 类型参与比较，其他类型总是返回 false
impl PartialEq<&str> for Frame {
    fn eq(&self, other: &&str) -> bool {
        match self {
            Frame::Simple(s) => s.eq(other),
            Frame::Bulk(s) => s.eq(other),
            _ => false,
        }
    }
}

/// 【知识点：Display 实现】
/// 格式化输出 Frame，用于：
/// 1. 调试：打印帧内容
/// 2. 错误信息：生成人类可读的错误描述
/// 3. 日志：记录通信内容
/// 4. 测试：验证帧内容
impl fmt::Display for Frame {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        use std::str;

        match self {
            Frame::Simple(response) => response.fmt(fmt),
            Frame::Error(msg) => write!(fmt, "error: {}", msg),
            Frame::Integer(num) => num.fmt(fmt),
            Frame::Bulk(msg) => match str::from_utf8(msg) {
                Ok(string) => string.fmt(fmt),
                Err(_) => write!(fmt, "{:?}", msg),
            },
            Frame::Null => "(nil)".fmt(fmt),
            Frame::Array(parts) => {
                for (i, part) in parts.iter().enumerate() {
                    if i > 0 {
                        write!(fmt, " ")?;
                    }
                    part.fmt(fmt)?;
                }
                Ok(())
            }
        }
    }
}

/// 【知识点：辅助函数 - peek_u8】
/// 预览下一个字节但不移动游标
///
/// 【知识点：Cursor 的工作原理】
/// Cursor 实现了在内存缓冲区上的 IO trait（Read, BufRead, Seek）
/// 它维护一个内部位置指针，允许随机访问
/// peek_u8 使用 chunk() 查看当前位置的数据而不移动指针
fn peek_u8(src: &mut Cursor<&[u8]>) -> Result<u8, Error> {
    if !src.has_remaining() {
        return Err(Error::Incomplete);
    }
    Ok(src.chunk()[0])
}

/// 【知识点：辅助函数 - get_u8】
/// 读取并消耗一个字节，移动游标位置
fn get_u8(src: &mut Cursor<&[u8]>) -> Result<u8, Error> {
    if !src.has_remaining() {
        return Err(Error::Incomplete);
    }
    Ok(src.get_u8())
}

/// 【知识点：辅助函数 - skip】
/// 跳过指定数量的字节
/// 用于跳过 \r\n 或批量字符串的数据部分
fn skip(src: &mut Cursor<&[u8]>, n: usize) -> Result<(), Error> {
    if src.remaining() < n {
        return Err(Error::Incomplete);
    }
    src.advance(n);
    Ok(())
}

/// 【知识点：辅助函数 - get_decimal】
/// 读取以 \r\n 结尾的十进制数字
/// 使用 atoi crate 高效解析 ASCII 数字
fn get_decimal(src: &mut Cursor<&[u8]>) -> Result<u64, Error> {
    use atoi::atoi;
    let line = get_line(src)?;
    atoi::<u64>(line).ok_or_else(|| "protocol error; invalid frame format".into())
}

/// 【知识点：辅助函数 - get_line】
/// 查找并返回一行数据（以 \r\n 结尾）
///
/// 工作原理：
/// 1. 从当前位置开始扫描
/// 2. 找到 \r\n 后返回其前的数据
/// 3. 移动游标到 \n 之后
/// 4. 如果没找到返回 Incomplete
fn get_line<'a>(src: &mut Cursor<&'a [u8]>) -> Result<&'a [u8], Error> {
    let start = src.position() as usize;
    let end = src.get_ref().len() - 1;

    for i in start..end {
        if src.get_ref()[i] == b'\r' && src.get_ref()[i + 1] == b'\n' {
            src.set_position((i + 2) as u64);
            return Ok(&src.get_ref()[start..i]);
        }
    }

    Err(Error::Incomplete)
}

// 各种 From 实现，方便错误转换

impl From<String> for Error {
    fn from(src: String) -> Error {
        Error::Other(src.into())
    }
}

impl From<&str> for Error {
    fn from(src: &str) -> Error {
        src.to_string().into()
    }
}

impl From<FromUtf8Error> for Error {
    fn from(_src: FromUtf8Error) -> Error {
        "protocol error; invalid frame format".into()
    }
}

impl From<TryFromIntError> for Error {
    fn from(_src: TryFromIntError) -> Error {
        "protocol error; invalid frame format".into()
    }
}

impl std::error::Error for Error {}

impl fmt::Display for Error {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Error::Incomplete => "stream ended early".fmt(fmt),
            Error::Other(err) => err.fmt(fmt),
        }
    }
}
