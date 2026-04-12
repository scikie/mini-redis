use crate::{Connection, Db, Frame, Parse};

use bytes::Bytes;
use tracing::{debug, instrument};

/// Redis GET 命令结构体
///
/// GET 命令用于获取指定 key 对应的值。
/// 如果 key 不存在，返回特殊的 nil 值（Null 帧）。
/// 如果 key 存在但存储的不是字符串类型，会返回错误，因为 GET 只处理字符串值。
#[derive(Debug)]
pub struct Get {
    /// 要获取的键名
    /// 使用 String 类型存储，确保拥有所有权，避免生命周期问题
    key: String,
}

impl Get {
    /// 创建一个新的 GET 命令实例
    ///
    /// # 参数
    /// - `key`: 要获取的键名，使用 `impl ToString` 作为参数类型
    ///   这种设计非常灵活，可以接受任何能转换为字符串的类型：
    ///   - `&str` (字符串切片)
    ///   - `String` (字符串)
    ///   - `&String` (字符串引用)
    ///   这样调用者就不用手动转换类型了
    ///
    /// # 示例
    /// ```rust,ignore
    /// let cmd1 = Get::new("mykey");      // &str
    /// let cmd2 = Get::new(String::from("key")); // String
    /// ```
    pub fn new(key: impl ToString) -> Get {
        Get {
            // 将传入的类型转换为 String
            key: key.to_string(),
        }
    }

    /// 获取键名的引用
    ///
    /// # 设计说明
    /// - 返回 `&str` 而不是 `String`，避免不必要的克隆（clone）
    /// - 调用者只需要读取键名，不需要所有权
    /// - 符合 Rust 的零成本抽象原则
    ///
    /// # 返回
    /// 返回键名的字符串切片引用
    pub fn key(&self) -> &str {
        &self.key
    }

    /// 从 Parse 解析器中解析 GET 命令参数
    ///
    /// # 参数解析流程
    /// - `parse`: 解析器，提供类似游标的 API 从 Frame 中读取字段
    /// - 此时整个帧已经从 socket 接收完毕
    /// - "GET" 字符串已经被消费（由命令分发器处理）
    ///
    /// # 错误处理
    /// 使用 `?` 操作符传播错误，如果：
    /// - 输入已完全消费（没有更多参数）
    /// - 下一个值不是有效的字符串
    ///
    /// # 命令格式
    /// ```text
    /// GET key
    /// ```
    /// 期望接收一个包含两个元素的数组帧：["GET", "key"]
    pub(crate) fn parse_frames(parse: &mut Parse) -> crate::Result<Get> {
        // 从解析器中获取下一个字符串参数作为 key
        // ? 操作符：如果解析失败（如类型不匹配或数据耗尽），立即返回错误
        let key = parse.next_string()?;

        // 构造 Get 实例并返回
        Ok(Get { key })
    }

    /// 执行 GET 命令（命令的核心逻辑）
    ///
    /// # 参数
    /// - `self`: 命令实例，获取所有权后执行
    /// - `db`: 数据库实例的引用，用于查询数据
    /// - `dst`: 连接对象的可变引用，用于写入响应
    ///
    /// # tracing 的 #[instrument] 宏详解
    /// - 自动为函数创建 span，用于分布式追踪和日志记录
    /// - `skip(self, db, dst)` 表示这些字段不记录到 span 中：
    ///   - `self`: 避免记录可能很大的数据结构
    ///   - `db`: 数据库连接通常不需要在日志中显示
    ///   - `dst`: 连接对象包含底层 socket，不适合记录
    /// - 自动记录函数的进入和退出
    /// - 可以配合 debug!、info! 等宏使用
    ///
    /// # 执行流程
    /// 1. 从数据库查询 key 对应的值
    /// 2. 如果存在，返回 Bulk 帧（包含值的二进制数据）
    /// 3. 如果不存在，返回 Null 帧（Redis 的 nil）
    /// 4. 使用 debug! 宏记录响应（仅在调试级别启用）
    /// 5. 将响应帧写入连接，发送给客户端
    #[instrument(skip(self, db, dst))]
    pub(crate) async fn apply(self, db: &Db, dst: &mut Connection) -> crate::Result<()> {
        // 从共享的数据库状态中查询值
        // db.get 返回 Option<Bytes>，使用 if let 进行模式匹配
        let response = if let Some(value) = db.get(&self.key) {
            // key 存在：使用 Bulk 帧包装值
            // Bulk 帧用于传输二进制安全的字符串数据
            Frame::Bulk(value)
        } else {
            // key 不存在：返回 Null 帧
            // 这是 Redis 协议中表示 "nil" 的方式
            Frame::Null
        };

        // 使用 debug! 宏记录响应内容
        // ?response 使用 Debug 格式输出，便于调试
        debug!(?response);

        // 将响应帧异步写入连接
        // ? 操作符传播写入错误（如连接断开）
        dst.write_frame(&response).await?;

        Ok(())
    }

    /// 将 GET 命令序列化为 Frame（客户端使用）
    ///
    /// # 用途
    /// - 由客户端调用，将命令编码为帧格式
    /// - 通过网络发送给 Redis 服务器
    /// - 实现了命令的序列化（Serialization）
    ///
    /// # 序列化过程
    /// 1. 创建一个空的 Array 帧（Redis 数组类型）
    /// 2. 压入命令名 "get"（转换为 Bytes）
    /// 3. 压入 key（转换为 Bytes）
    /// 4. 返回构建好的帧
    ///
    /// # 生成的帧格式
    /// ```text
    /// *2\r\n          // 数组，包含 2 个元素
    /// $3\r\nget\r\n   // 第一个元素：bulk 字符串 "get"（3 字节）
    /// $5\r\nmykey\r\n // 第二个元素：bulk 字符串 key（5 字节）
    /// ```
    pub(crate) fn into_frame(self) -> Frame {
        // 创建一个空的 Array 帧
        // Array 是 Redis 协议中用于表示命令和复合结构的类型
        let mut frame = Frame::array();

        // 压入命令名 "get"
        // Bytes::from 从字节切片创建 Bytes 对象（零拷贝）
        frame.push_bulk(Bytes::from("get".as_bytes()));

        // 压入 key
        // self.key.into_bytes() 将 String 转换为 Vec<u8>
        // 再转换为 Bytes，用于网络传输
        frame.push_bulk(Bytes::from(self.key.into_bytes()));

        // 返回构建完成的帧
        frame
    }
}
