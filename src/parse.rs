use crate::Frame;

use bytes::Bytes;
use std::{fmt, str, vec};

/// 命令解析工具
///
/// 命令以数组帧（array frame）的形式表示，数组中的每个元素都是一个"token"（词元）。
/// Parse结构体使用游标式（cursor-like）API来逐个提取这些词元。
/// 每个命令结构体都包含一个`parse_frame`方法，使用Parse来提取其字段。
///
/// # 为什么需要专门的解析器？
///
/// 1. **统一解析逻辑**：将复杂的帧解析逻辑集中在一处，避免重复代码
/// 2. **类型安全**：在解析时进行运行时类型检查，确保数据格式正确
/// 3. **消费语义**：通过迭代器消费帧数据，确保每个参数只被处理一次
/// 4. **错误上下文**：提供详细的错误信息，便于调试协议问题
///
/// # 游标式设计思想
///
/// 类似于数据库游标或文件光标，Parse维护一个当前位置，通过`next_*`方法
/// 逐个提取参数。这种设计允许命令解析器按顺序处理参数，并在最后验证
/// 是否所有参数都被正确消费。
#[derive(Debug)]
pub(crate) struct Parse {
    /// 数组帧的迭代器。
    ///
    /// vec::IntoIter是Vec的所有权迭代器，它会消耗（consume）原Vec。
    /// 这意味着一旦创建Parse，原始的Frame::Array就被转移了所有权，
    /// 无法再被其他地方使用。这种设计确保了解析过程对帧的独占访问。
    ///
    /// 迭代器在这里充当游标：每次调用next()都会前进到下一个元素，
    /// 同时维护当前位置状态。
    parts: vec::IntoIter<Frame>,
}

/// 解析帧时遇到的错误。
///
/// 只有`EndOfStream`错误在运行时被特殊处理（例如，等待更多数据）。
/// 所有其他错误都会导致连接被终止。
///
/// # 错误类型说明
///
/// - `EndOfStream`：当尝试提取参数但帧数据已耗尽时返回。这通常意味着
///   客户端发送的命令缺少必要的参数，或者协议帧不完整。
///
/// - `Other`：所有其他类型的错误，包括：
///   - 类型不匹配（期望字符串但得到整数）
///   - 无效的UTF-8编码
///   - 无法解析为数字的字符串
///   - 多余的未预期参数
#[derive(Debug)]
pub(crate) enum ParseError {
    /// 尝试提取值失败，因为帧已经完全被消费。
    ///
    /// 这表示客户端发送的命令缺少必需的参数。
    EndOfStream,

    /// 所有其他错误
    Other(crate::Error),
}

impl Parse {
    /// 创建一个新的`Parse`来解析`frame`的内容。
    ///
    /// # 参数
    ///
    /// * `frame` - 待解析的帧，必须是Frame::Array类型
    ///
    /// # 返回值
    ///
    /// 如果`frame`是数组帧，返回Ok(Parse)；否则返回Err。
    ///
    /// # 类型检查
    ///
    /// 使用match进行穷尽式类型检查：
    /// - Frame::Array(array)：预期的数组帧，提取内部Vec
    /// - frame（其他所有类型）：协议错误，构造错误信息
    ///
    /// # 所有权转移
    ///
    /// `array.into_iter()`将Vec的所有权转移给IntoIter迭代器。
    /// 此后原Vec不再可用，但迭代器可以逐个产生其中的Frame。
    pub(crate) fn new(frame: Frame) -> Result<Parse, ParseError> {
        // match进行类型检查：验证frame是否为数组帧
        // 这是协议要求：Redis命令总是以数组形式发送
        let array = match frame {
            Frame::Array(array) => array,
            // 如果不是数组帧，构造详细的错误信息，包含实际收到的帧类型
            frame => return Err(format!("protocol error; expected array, got {:?}", frame).into()),
        };

        // 创建Parse，将Vec转换为所有权迭代器
        // IntoIter会消费原Vec，这是必要的，因为解析过程需要修改状态（游标前进）
        Ok(Parse {
            parts: array.into_iter(),
        })
    }

    /// 返回下一个条目。数组帧是帧的数组，所以下一个条目就是一个帧。
    ///
    /// # 可见性
    ///
    /// 这是一个私有方法（fn而非pub fn），仅供Parse内部使用。
    /// 外部代码应该使用类型特定的提取方法如`next_string()`、`next_bytes()`等。
    ///
    /// # ok_or的用法
    ///
    /// `self.parts.next()`返回Option<Frame>：
    /// - Some(frame)：还有数据，返回Ok(frame)
    /// - None：数据耗尽，使用ok_or转换为Err(ParseError::EndOfStream)
    ///
    /// ok_or是Option的方法，将None映射为指定的Err值
    fn next(&mut self) -> Result<Frame, ParseError> {
        self.parts.next().ok_or(ParseError::EndOfStream)
    }

    /// 将下一个条目作为字符串返回。
    ///
    /// # 支持的帧类型
    ///
    /// - `Frame::Simple`：简单字符串，直接返回
    /// - `Frame::Bulk`：批量字符串，需要UTF-8解码
    ///
    /// # 错误处理
    ///
    /// - 如果下一个条目不是字符串类型，返回协议错误
    /// - 如果是Bulk帧但包含无效的UTF-8序列，返回解码错误
    ///
    /// # ?操作符的传播
    ///
    /// `self.next()?`首先尝试获取下一个帧。如果失败（EndOfStream），
    /// ?操作符会立即返回Err，不会继续执行match。
    pub(crate) fn next_string(&mut self) -> Result<String, ParseError> {
        match self.next()? {
            // Simple和Bulk表示都可能是字符串。字符串被解析为UTF-8。
            //
            // 虽然错误也以字符串形式存储，但它们被认为是不同的类型。
            Frame::Simple(s) => Ok(s),
            // Bulk帧包含原始字节，需要验证UTF-8编码
            // str::from_utf8返回Result，如果字节不是有效的UTF-8则返回Err
            Frame::Bulk(data) => str::from_utf8(&data[..])
                // 成功时转换为String（分配新内存）
                .map(|s| s.to_string())
                // 失败时转换为ParseError，使用From<&str>实现
                .map_err(|_| "protocol error; invalid string".into()),
            // 其他帧类型都不是有效的字符串表示
            frame => Err(format!(
                "protocol error; expected simple frame or bulk frame, got {:?}",
                frame
            )
            .into()),
        }
    }

    /// 将下一个条目作为原始字节返回。
    ///
    /// # 支持的帧类型
    ///
    /// - `Frame::Simple`：简单字符串，转换为Bytes
    /// - `Frame::Bulk`：批量字符串，直接返回已有的Bytes
    ///
    /// # Simple到Bytes的转换
    ///
    /// String.into_bytes()将String转换为Vec<u8>，
    /// 然后Bytes::from将其包装为Bytes类型（零拷贝或最小拷贝）。
    ///
    /// 与next_string不同，这个方法不进行UTF-8验证，可以处理任意二进制数据。
    pub(crate) fn next_bytes(&mut self) -> Result<Bytes, ParseError> {
        match self.next()? {
            // Simple和Bulk表示都可能是原始字节。
            //
            // 虽然错误也以字符串形式存储并且可以表示为原始字节，
            // 但它们被认为是不同的类型。
            Frame::Simple(s) => Ok(Bytes::from(s.into_bytes())),
            // Bulk帧已经包含Bytes，直接返回
            Frame::Bulk(data) => Ok(data),
            frame => Err(format!(
                "protocol error; expected simple frame or bulk frame, got {:?}",
                frame
            )
            .into()),
        }
    }

    /// 将下一个条目作为整数返回。
    ///
    /// 这包括`Simple`、`Bulk`和`Integer`帧类型。`Simple`和
    /// `Bulk`帧类型会被解析为整数。
    ///
    /// 如果下一个条目不能被表示为整数，则返回错误。
    ///
    /// # atoi crate的使用
    ///
    /// atoi是一个高效的ASCII到整数转换库，直接解析字节切片，
    /// 避免了先转换为String再解析的开销。
    ///
    /// # const MSG的使用
    ///
    /// 将错误消息定义为常量：
    /// 1. 避免魔法字符串重复
    /// 2. 确保错误消息一致性
    /// 3. 编译时确定，零运行时开销
    ///
    /// # 支持的帧类型
    ///
    /// - Frame::Integer：已经是整数，直接返回
    /// - Frame::Simple：解析字符串内容为整数
    /// - Frame::Bulk：解析字节内容为整数
    pub(crate) fn next_int(&mut self) -> Result<u64, ParseError> {
        use atoi::atoi;

        const MSG: &str = "protocol error; invalid number";

        match self.next()? {
            // 整数帧类型已经以整数形式存储，直接返回
            Frame::Integer(v) => Ok(v),
            // 简单和批量帧必须解析为整数。如果解析失败，返回错误。
            // atoi::<u64>尝试将字节解析为无符号64位整数
            // ok_or_else在解析失败时 lazily 构造错误
            Frame::Simple(data) => atoi::<u64>(data.as_bytes()).ok_or_else(|| MSG.into()),
            Frame::Bulk(data) => atoi::<u64>(&data).ok_or_else(|| MSG.into()),
            frame => Err(format!("protocol error; expected int frame but got {:?}", frame).into()),
        }
    }

    /// 确保数组中没有更多条目。
    ///
    /// # 验证目的
    ///
    /// 这个方法用于在命令解析结束时验证：
    /// 1. 所有预期的参数都已被消费
    /// 2. 没有多余的、未预期的参数
    ///
    /// # 使用场景
    ///
    /// 每个命令的parse_frames方法最后都应该调用finish()，
    /// 以确保客户端没有发送过多的参数。
    ///
    /// # 示例
    ///
    /// ```rust,ignore
    /// let cmd = Get::parse_frames(&mut parse)?;
    /// parse.finish()?; // 确保没有额外参数
    /// ```
    pub(crate) fn finish(&mut self) -> Result<(), ParseError> {
        // 检查迭代器是否还有更多元素
        if self.parts.next().is_none() {
            // 没有更多元素，所有参数都被正确消费
            Ok(())
        } else {
            // 还有未消费的元素，这是协议错误
            // 客户端发送了比预期更多的参数
            Err("protocol error; expected end of frame, but there was more".into())
        }
    }
}

/// 从String转换为ParseError
///
/// # 为什么需要这个实现
///
/// 这允许直接使用String构造ParseError::Other：
/// ```rust,ignore
/// return Err("some error".to_string().into());
/// // 等价于：
/// return Err(ParseError::Other("some error".to_string().into()));
/// ```
///
/// # 错误链
///
/// String -> crate::Error -> ParseError::Other
/// 使用双重From转换：先转为crate::Error，再包装为ParseError::Other
impl From<String> for ParseError {
    fn from(src: String) -> ParseError {
        ParseError::Other(src.into())
    }
}

/// 从&str转换为ParseError
///
/// # 为什么需要这个实现
///
/// 这允许直接使用字符串字面量构造ParseError，无需显式分配String：
/// ```rust,ignore
/// return Err("protocol error".into()); // &str自动转换
/// // 不需要：return Err("protocol error".to_string().into());
/// ```
///
/// # 实现细节
///
/// 1. 先将&str转换为String（分配内存）
/// 2. 然后复用String的From实现
///
/// 这种分层设计避免了代码重复。
impl From<&str> for ParseError {
    fn from(src: &str) -> ParseError {
        src.to_string().into()
    }
}

/// 为ParseError实现Display trait
///
/// # 用途
///
/// 允许ParseError以人类可读的格式打印：
/// ```rust,ignore
/// println!("Error: {}", parse_error);
/// ```
///
/// # 格式化规则
///
/// - EndOfStream：标准协议错误消息
/// - Other：委托给内部错误的Display实现
impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::EndOfStream => "protocol error; unexpected end of stream".fmt(f),
            ParseError::Other(err) => err.fmt(f),
        }
    }
}

/// 为ParseError实现std::error::Error trait
///
/// # 为什么需要这个实现
///
/// 1. **生态兼容性**：标准错误trait，允许与其他错误处理库互操作
/// 2. **错误链支持**：可以向上传播为Box<dyn std::error::Error>
/// 3. **调试信息**：与?操作符和anyhow/eyre等库兼容
///
/// # 自动派生
///
/// 这个实现是空的（`{}`），因为：
/// - 默认的source()返回None（ParseError::Other包含的错误会正确处理）
/// - Debug和Display已经由其他实现提供
/// - 不需要自定义的错误源链
impl std::error::Error for ParseError {}
