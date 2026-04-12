use crate::cmd::{Parse, ParseError};
use crate::{Connection, Db, Frame};

use bytes::Bytes;
use std::time::Duration;
use tracing::debug;

/// Redis SET 命令
///
/// 将键 `key` 设置为保存字符串 `value`。
/// 如果 `key` 已经持有值，它会被覆盖，无论其类型如何。
/// 成功执行 SET 操作后，与该键关联的任何先前的生存时间都会被丢弃。
///
/// # 支持的选项
///
/// 目前支持以下选项：
///
/// * EX `seconds` -- 设置指定的过期时间，以秒为单位。
/// * PX `milliseconds` -- 设置指定的过期时间，以毫秒为单位。
#[derive(Debug)]
pub struct Set {
    /// 查找键
    /// 使用 String 类型因为键通常是可读的文本
    key: String,

    /// 要存储的值
    /// 使用 Bytes 而不是 String 的原因：
    /// 1. Redis 的值可以是任意二进制数据，不限于 UTF-8 字符串
    /// 2. Bytes 提供廉价的克隆（引用计数），适合在网络传输中共享
    /// 3. 与 Frame 类型的内部表示保持一致，避免不必要的转换
    value: Bytes,

    /// 键的过期时间
    /// 使用 Option<Duration> 表示这是一个可选参数：
    /// - Some(Duration) 表示设置了过期时间
    /// - None 表示不设置过期时间（永久存储）
    expire: Option<Duration>,
}

impl Set {
    /// 创建一个新的 `Set` 命令，将 `key` 设置为 `value`
    ///
    /// 参数：
    /// - `key`: 键，可以是任何实现了 ToString 的类型
    /// - `value`: 值，Bytes 类型，支持任意二进制数据
    /// - `expire`: 可选的过期时间，None 表示永不过期
    ///
    /// # 示例
    ///
    /// ```rust,ignore
    /// let cmd = Set::new("mykey", Bytes::from("hello"), Some(Duration::from_secs(60)));
    /// ```
    pub fn new(key: impl ToString, value: Bytes, expire: Option<Duration>) -> Set {
        Set {
            key: key.to_string(),
            value,
            expire,
        }
    }

    /// 获取键的引用
    ///
    /// 返回 `&str` 而不是 `&String`：
    /// - 更通用的接口，调用方不需要关心内部存储类型
    /// - 符合 Rust 的 API 设计惯例（接受 &str，返回 &str）
    pub fn key(&self) -> &str {
        &self.key
    }

    /// 获取值的引用
    ///
    /// 返回 `&Bytes`：
    /// - Bytes 是引用计数的，克隆代价低
    /// - 返回引用避免所有权转移，允许后续继续使用
    pub fn value(&self) -> &Bytes {
        &self.value
    }

    /// 获取过期时间
    ///
    /// 返回 `Option<Duration>`：
    /// - Some(Duration) 表示设置了过期时间
    /// - None 表示永不过期
    pub fn expire(&self) -> Option<Duration> {
        self.expire
    }

    /// 从接收到的帧解析 `Set` 实例
    ///
    /// `Parse` 参数提供了一个类似游标的 API 来从 `Frame` 中读取字段。
    /// 此时，整个帧已经从套接字接收完成。
    ///
    /// `SET` 字符串已经被消费（由调用方处理）。
    ///
    /// # 返回值
    ///
    /// 成功时返回 `Set` 值。如果帧格式错误，返回 `Err`。
    ///
    /// # 格式
    ///
    /// 期望一个包含至少 3 个条目的数组帧：
    ///
    /// ```text
    /// SET key value [EX seconds|PX milliseconds]
    /// ```
    pub(crate) fn parse_frames(parse: &mut Parse) -> crate::Result<Set> {
        use ParseError::EndOfStream;

        // ========== 解析必需参数 ==========

        // 读取要设置的键。这是必需字段。
        // ? 运算符：如果解析失败，立即返回错误
        let key = parse.next_string()?;

        // 读取要设置的值。这也是必需字段。
        // 使用 next_bytes() 而不是 next_string()：
        // - 支持二进制数据，不限于 UTF-8
        // - Redis 的值可以是任意字节序列
        let value = parse.next_bytes()?;

        // ========== 解析可选参数 ==========

        // 过期时间是可选的。如果没有更多参数，则设置为 None。
        // 这种设计模式在 Rust 中很常见：先设为 None，根据条件可能改为 Some
        let mut expire = None;

        // 尝试解析下一个字符串（选项标识符）
        // 使用 match 处理多种可能的情况
        match parse.next_string() {
            // 情况 1: EX 选项 - 以秒为单位设置过期时间
            // to_uppercase() 确保命令大小写不敏感（"EX", "ex", "Ex" 都有效）
            Ok(s) if s.to_uppercase() == "EX" => {
                // 下一个值是一个整数，表示秒数
                let secs = parse.next_int()?;
                // Duration::from_secs 将秒数转换为 Duration
                expire = Some(Duration::from_secs(secs));
            }
            // 情况 2: PX 选项 - 以毫秒为单位设置过期时间
            Ok(s) if s.to_uppercase() == "PX" => {
                // 下一个值是一个整数，表示毫秒数
                let ms = parse.next_int()?;
                // Duration::from_millis 将毫秒数转换为 Duration
                expire = Some(Duration::from_millis(ms));
            }
            // 情况 3: 其他未知的选项
            // 目前 mini-redis 不支持 SET 的其他选项（如 NX, XX, KEEPTTL 等）
            // 返回错误会导致连接被终止，但其他连接继续正常运行
            Ok(_) => return Err("currently `SET` only supports the expiration option".into()),

            // 情况 4: 没有更多参数（EndOfStream 错误）
            // 这是正常的运行时情况，表示没有指定 SET 选项
            // 键将永久存储（expire 保持为 None）
            Err(EndOfStream) => {}

            // 情况 5: 其他类型的错误
            // 所有其他错误都会冒泡传播，导致连接被终止
            // 这可能是协议错误或 I/O 错误
            Err(err) => return Err(err.into()),
        }

        // 构造并返回 Set 命令实例
        Ok(Set { key, value, expire })
    }

    /// 将 `Set` 命令应用到指定的 `Db` 实例
    ///
    /// 响应被写入 `dst`。这由服务器调用以执行接收到的命令。
    ///
    /// # instrument 宏
    ///
    /// `#[instrument(skip(self, db, dst))]` 是 tracing 的注解：
    /// - 为此函数创建一个 span 用于日志跟踪
    /// - skip 表示这些字段不记录到日志中（避免过大或敏感数据）
    pub(crate) async fn apply(self, db: &Db, dst: &mut Connection) -> crate::Result<()> {
        // 在共享数据库状态中设置值
        // db.set 内部处理：
        // - 存储键值对
        // - 如果 expire 为 Some，设置过期任务
        // - 如果 expire 为 None，确保没有过期任务
        db.set(self.key, self.value, self.expire);

        // 创建成功响应并写入 `dst`
        // Redis 协议规定 SET 成功返回简单字符串 "OK"
        let response = Frame::Simple("OK".to_string());

        // debug! 宏记录响应内容，? 表示使用 Debug 格式
        debug!(?response);

        // 将响应帧写入连接，await 等待写入完成
        // ? 传播 I/O 错误
        dst.write_frame(&response).await?;

        Ok(())
    }

    /// 将命令转换为等效的 `Frame`
    ///
    /// 这由客户端在编码 `Set` 命令发送到服务器时调用。
    /// 序列化过程：将 Set 结构体转换为可通过网络传输的 Frame 格式
    pub(crate) fn into_frame(self) -> Frame {
        // 创建一个数组类型的帧，用于存储命令的各个部分
        let mut frame = Frame::array();

        // 添加命令名称 "set"（小写，Redis 协议不区分大小写）
        // push_bulk 用于添加二进制安全字符串（Bulk String）
        frame.push_bulk(Bytes::from("set".as_bytes()));

        // 添加键，转换为字节序列
        frame.push_bulk(Bytes::from(self.key.into_bytes()));

        // 添加值（已经是 Bytes 类型）
        frame.push_bulk(self.value);

        // 如果设置了过期时间，添加过期选项
        if let Some(ms) = self.expire {
            // Redis 协议支持两种过期时间格式：
            // 1. SET key value EX seconds    - 秒
            // 2. SET key value PX milliseconds - 毫秒
            //
            // 我们选择第二种（PX 毫秒）的原因：
            // - 毫秒提供更高的精度
            // - src/bin/cli.rs 中的 duration_from_ms_str() 以毫秒解析过期参数
            // - 内部统一使用毫秒避免精度丢失

            // 添加 "px" 选项标识符
            frame.push_bulk(Bytes::from("px".as_bytes()));

            // 将 Duration 转换为毫秒数，作为整数添加
            // as_millis() 返回 u128，需要转换为 u64
            frame.push_int(ms.as_millis() as u64);
        }

        frame
    }
}
