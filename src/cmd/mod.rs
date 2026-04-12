//! Redis 命令模块入口
//!
//! 本模块是 mini-redis 命令系统的核心入口，负责：
//! 1. 组织各个具体的命令子模块
//! 2. 定义统一的 Command 枚举类型
//! 3. 实现命令解析（from_frame）
//! 4. 实现命令分发（apply）
//!
//! # 命令模式（Command Pattern）
//!
//! 本模块采用**命令模式**设计，将每个 Redis 命令封装为独立的对象：
//! - **请求封装**：每个命令都封装了自己的参数和执行逻辑
//! - **统一接口**：所有命令都遵循相同的解析和执行接口
//! - **灵活扩展**：新增命令只需添加子模块和枚举变体，不影响现有代码
//! - **解耦**：命令的解析、存储、执行逻辑分离
//!
//! # 子模块组织方式
//!
//! 每个 Redis 命令都有独立的子模块：
//! - `get` - 获取键值
//! - `set` - 设置键值
//! - `publish` - 发布消息到频道
//! - `subscribe` - 订阅频道（包含 Unsubscribe 命令）
//! - `ping` - 检测连接
//! - `unknown` - 处理未知命令
//!
//! 这种组织方式实现了单一职责原则，每个命令的实现都在独立文件中。

/// Get 命令子模块
/// 
/// 实现 Redis GET 命令，用于从数据库中获取指定键的值
mod get;
/// 将 Get 命令结构体重导出到模块外部
/// 
/// 这样外部代码可以直接使用 `cmd::Get` 而不需要 `cmd::get::Get`
pub use get::Get;

/// Publish 命令子模块
/// 
/// 实现 Redis PUBLISH 命令，用于向指定频道发布消息
mod publish;
/// 将 Publish 命令结构体重导出
/// 
/// 外部代码可以直接使用 `cmd::Publish`
pub use publish::Publish;

/// Set 命令子模块
/// 
/// 实现 Redis SET 命令，用于设置键值对，支持过期时间等选项
mod set;
/// 将 Set 命令结构体重导出
/// 
/// 外部代码可以直接使用 `cmd::Set`
pub use set::Set;

/// Subscribe 命令子模块
/// 
/// 实现 Redis SUBSCRIBE 和 UNSUBSCRIBE 命令，用于频道订阅管理
mod subscribe;
/// 将 Subscribe 和 Unsubscribe 两个命令一起重导出
/// 
/// # 设计说明
/// Subscribe 和 Unsubscribe 密切相关：
/// - 它们操作相同的订阅状态
/// - Unsubscribe 只能在 Subscribe 的上下文中使用
/// - 共享订阅管理的内部状态
/// 因此将它们放在同一个子模块中管理
pub use subscribe::{Subscribe, Unsubscribe};

/// Ping 命令子模块
/// 
/// 实现 Redis PING 命令，用于检测服务器连接状态
mod ping;
/// 将 Ping 命令结构体重导出
/// 
/// 外部代码可以直接使用 `cmd::Ping`
pub use ping::Ping;

/// Unknown 命令子模块
/// 
/// 处理服务器不识别的命令，返回标准错误响应
mod unknown;
/// 将 Unknown 命令结构体重导出
/// 
/// Unknown 命令用于优雅处理不支持的命令
pub use unknown::Unknown;

// 导入核心组件，用于命令解析和执行
// Connection: 客户端连接，用于发送响应
// Db: 数据库实例，存储键值数据
// Frame: Redis 协议帧，命令的数据载体
// Parse: 解析器，用于从 Frame 中提取命令参数
// ParseError: 解析错误类型
// Shutdown: 关闭信号，用于优雅停止
use crate::{Connection, Db, Frame, Parse, ParseError, Shutdown};

/// 命令枚举 - 所有支持的 Redis 命令的联合类型
///
/// 这是命令模式的核心实现，将不同类型的命令封装为统一的枚举变体。
/// 使用枚举作为**代数数据类型（ADT, Algebraic Data Type）**，
/// 每个变体代表一种具体的命令类型。
///
/// # 设计优势
///
/// 1. **类型安全**：编译时保证处理的命令类型有效
/// 2. **穷尽检查**：match 表达式要求处理所有变体
/// 3. **统一接口**：所有命令通过同一枚举类型传递
/// 4. **零成本抽象**：运行时无额外开销
///
/// # 变体说明
///
/// - `Get(Get)` - 获取键值命令，包含 Get 结构体实例
/// - `Publish(Publish)` - 发布消息命令，包含 Publish 结构体实例
/// - `Set(Set)` - 设置键值命令，包含 Set 结构体实例
/// - `Subscribe(Subscribe)` - 订阅频道命令，包含 Subscribe 结构体实例
/// - `Unsubscribe(Unsubscribe)` - 取消订阅命令，包含 Unsubscribe 结构体实例
/// - `Ping(Ping)` - 心跳检测命令，包含 Ping 结构体实例
/// - `Unknown(Unknown)` - 未知命令处理，包含 Unknown 结构体实例和原始命令名
///
/// # Unknown 命令的设计
///
/// Unknown 不是真正的 Redis 命令，而是本实现的**错误处理策略**：
/// - 当收到不认识的命令名时，不立即报错
/// - 创建 Unknown 变体保存原始命令名
/// - 在执行阶段返回标准错误响应
/// - 这符合 Redis 协议：服务器应返回 `-ERR Unknown command` 而非断开连接
#[derive(Debug)]
pub enum Command {
    Get(Get),
    Publish(Publish),
    Set(Set),
    Subscribe(Subscribe),
    Unsubscribe(Unsubscribe),
    Ping(Ping),
    Unknown(Unknown),
}

impl Command {
    /// 从 Redis 协议帧解析命令
    ///
    /// 这是命令解析的入口方法，将网络接收的 Frame 转换为具体的 Command 枚举。
    /// 
    /// # 解析流程
    ///
    /// 1. **包装 Parse**：将 Frame 包装为 Parse 解析器，提供游标式 API
    /// 2. **提取命令名**：读取 Frame 中的第一个字符串（命令名）
    /// 3. **大小写转换**：使用 `to_lowercase()` 转为小写，实现**大小写不敏感**的命令匹配
    /// 4. **模式匹配**：根据命令名匹配对应变体，委托具体命令解析参数
    /// 5. **完整性检查**：调用 `finish()` 确保所有参数都被消费
    ///
    /// # 大小写不敏感的设计
    ///
    /// Redis 协议规定命令名是大小写不敏感的（GET/get/Get 等价）。
    /// 通过 `to_lowercase()` 统一转为小写后再匹配，简化模式匹配逻辑。
    ///
    /// # Unknown 命令的特殊处理
    ///
    /// 当命令名不匹配任何已知命令时：
    /// - 立即返回 `Command::Unknown`，保存原始命令名
    /// - **跳过 `finish()` 检查**：因为 Unknown 命令的参数格式未定义，
    ///   可能有剩余字段，这是预期行为而非错误
    ///
    /// # 参数
    ///
    /// - `frame`: 从网络接收的 Redis 协议帧，必须是数组类型（Array variant）
    ///
    /// # 返回值
    ///
    /// - `Ok(Command)` - 成功解析的命令
    /// - `Err(...)` - 解析失败（格式错误、无效参数等）
    ///
    /// # 示例
    ///
    /// Frame: `["GET", "mykey"]` → Command::Get(Get { key: "mykey" })
    pub fn from_frame(frame: Frame) -> crate::Result<Command> {
        // 创建 Parse 解析器，它将 Frame 包装为游标式 API
        // Parse 使得从 Frame 中顺序读取参数变得简单
        // Frame 必须是数组类型，否则会返回错误
        let mut parse = Parse::new(frame)?;

        // Redis 命令的第一个元素是命令名字符串
        // 读取命令名并转为小写，实现大小写不敏感匹配
        // 例如："GET", "get", "Get" 都会变成 "get"
        let command_name = parse.next_string()?.to_lowercase();

        // 根据命令名匹配对应的命令变体
        // 匹配成功后，委托具体命令结构体的 parse_frames 方法解析剩余参数
        let command = match &command_name[..] {
            "get" => Command::Get(Get::parse_frames(&mut parse)?),
            "publish" => Command::Publish(Publish::parse_frames(&mut parse)?),
            "set" => Command::Set(Set::parse_frames(&mut parse)?),
            "subscribe" => Command::Subscribe(Subscribe::parse_frames(&mut parse)?),
            "unsubscribe" => Command::Unsubscribe(Unsubscribe::parse_frames(&mut parse)?),
            "ping" => Command::Ping(Ping::parse_frames(&mut parse)?),
            _ => {
                // 命令名不匹配任何已知命令
                // 创建 Unknown 命令，保存原始命令名用于错误报告
                // 
                // 注意：这里使用 return 直接返回，跳过下面的 finish() 检查
                // 原因：Unknown 命令的参数格式未知，可能有未消费的字段
                // 如果我们强制消费所有字段，可能会丢失原始命令的完整信息
                return Ok(Command::Unknown(Unknown::new(command_name)));
            }
        };

        // 检查是否还有未消费的参数
        // 如果有剩余字段，说明 Frame 格式异常（参数过多）
        // 这种情况返回错误，因为可能是协议错误或客户端 Bug
        parse.finish()?;

        // 命令解析成功，返回构建好的 Command 枚举
        Ok(command)
    }

    /// 执行命令 - 命令分发的核心逻辑
    ///
    /// 这是**命令分发器**的实现，根据 Command 枚举的具体变体，
    /// 调用对应命令的 `apply` 方法执行实际操作。
    ///
    /// # 使用 use Command::* 简化代码
    ///
    /// `use Command::*` 将枚举变体直接引入作用域，使得 match 分支可以写成：
    /// ```rust,ignore
    /// match self {
    ///     Get(cmd) => ...  // 而不是 Command::Get(cmd)
    /// }
    /// ```
    /// 这让代码更简洁，提高可读性。
    ///
    /// # 命令执行方式
    ///
    /// 不同命令的执行签名不同：
    /// - 简单命令（Get/Set/Publish）：只需 db + dst 连接
    /// - 管理命令（Ping/Unknown）：只需 dst 连接，不需要数据库
    /// - 流式命令（Subscribe）：需要 db + dst + shutdown 信号
    ///
    /// # Unsubscribe 的特殊处理
    ///
    /// Unsubscribe 命令在独立上下文中**不被支持**，返回错误。
    /// 
    /// # 为什么 Unsubscribe 不能独立执行？
    ///
    /// Unsubscribe 的设计语义是"取消对某个频道的订阅"，这隐含前提：
    /// - 客户端必须先处于订阅状态（通过 Subscribe 命令）
    /// - Subscribe 命令会接管连接，进入流式响应模式
    /// - 在流式模式下，Unsubscribe 作为内部消息处理，而不是独立命令
    ///
    /// 因此，Unsubscribe 只能在 Subscribe 的上下文中使用，
    /// 如果作为独立命令收到，说明客户端状态异常，返回错误。
    ///
    /// # 参数
    ///
    /// - `self`: 要执行的命令（已解析的 Command 枚举）
    /// - `db`: 数据库实例引用，用于读写数据
    /// - `dst`: 客户端连接，用于发送响应
    /// - `shutdown`: 关闭信号，用于优雅停止长时间运行的命令（如 Subscribe）
    pub(crate) async fn apply(
        self,
        db: &Db,
        dst: &mut Connection,
        shutdown: &mut Shutdown,
    ) -> crate::Result<()> {
        // 引入枚举变体到当前作用域，简化 match 表达式
        // 这样可以直接写 Get(cmd) 而不是 Command::Get(cmd)
        use Command::*;

        // 模式匹配，根据命令变体调用对应的 apply 方法
        match self {
            // 简单查询/修改命令：需要数据库和连接
            Get(cmd) => cmd.apply(db, dst).await,
            Publish(cmd) => cmd.apply(db, dst).await,
            Set(cmd) => cmd.apply(db, dst).await,
            
            // 订阅命令：需要额外的 shutdown 信号用于优雅停止
            // Subscribe 是长时间运行的命令，需要监听关闭信号
            Subscribe(cmd) => cmd.apply(db, dst, shutdown).await,
            
            // 管理命令：只需要连接，不需要数据库
            Ping(cmd) => cmd.apply(dst).await,
            Unknown(cmd) => cmd.apply(dst).await,
            
            // Unsubscribe 在独立上下文中不支持
            // 它只能在 Subscribe 命令的流式上下文中使用
            Unsubscribe(_) => Err("`Unsubscribe` is unsupported in this context".into()),
        }
    }

    /// 获取命令的名称字符串
    ///
    /// 返回命令的字符串标识符，主要用于：
    /// - **日志记录**：记录处理的命令类型
    /// - **调试信息**：追踪命令执行流程
    /// - **监控统计**：按命令类型统计调用频率
    /// - **错误报告**：在错误信息中标识命令
    ///
    /// # 返回值
    ///
    /// - 标准命令返回固定的字符串（如 "get", "set"）
    /// - Unknown 命令返回实际的命令名（由 Unknown::get_name() 提供）
    ///
    /// # 注意
    ///
    /// Publish 返回 "pub" 而不是 "publish"，这是简写形式，
    /// 用于日志时节省空间。
    pub(crate) fn get_name(&self) -> &str {
        match self {
            Command::Get(_) => "get",
            Command::Publish(_) => "pub",      // 简写形式，节省日志空间
            Command::Set(_) => "set",
            Command::Subscribe(_) => "subscribe",
            Command::Unsubscribe(_) => "unsubscribe",
            Command::Ping(_) => "ping",
            // Unknown 命令返回原始命令名，便于调试未知的命令
            Command::Unknown(cmd) => cmd.get_name(),
        }
    }
}
