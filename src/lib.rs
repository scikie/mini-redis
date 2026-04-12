//! A minimal (i.e. very incomplete) implementation of a Redis server and
//! client.
//!
//! The purpose of this project is to provide a larger example of an
//! asynchronous Rust project built with Tokio. Do not attempt to run this in
//! production... seriously.
//!
//! # Layout
//!
//! The library is structured such that it can be used with guides. There are
//! modules that are public that probably would not be public in a "real" redis
//! client library.
//!
//! The major components are:
//!
//! * `server`: Redis server implementation. Includes a single `run` function
//!   that takes a `TcpListener` and starts accepting redis client connections.
//!
//! * `clients/client`: an asynchronous Redis client implementation. Demonstrates how to
//!   build clients with Tokio.
//!
//! * `cmd`: implementations of the supported Redis commands.
//!
//! * `frame`: represents a single Redis protocol frame. A frame is used as an
//!   intermediate representation between a "command" and the byte
//!   representation.

// ============================================================================
// 项目概述 - Project Overview
// ============================================================================
//
// 【项目背景】
// mini-redis 是一个使用 Rust 和 Tokio 构建的极简 Redis 服务器和客户端实现。
// 它的主要目的是作为学习异步 Rust 编程的示例项目。
//
// 【Redis 协议简介】
// Redis 使用 RESP (REdis Serialization Protocol) 协议进行通信：
// - 简单字符串: +OK\r\n
// - 错误: -ERR message\r\n
// - 整数: :100\r\n
// - 批量字符串: $5\r\nhello\r\n
// - 数组: *2\r\n$3\r\nGET\r\n$3\r\nkey\r\n
//
// 【为什么使用 Tokio？】
// Tokio 是 Rust 生态中最流行的异步运行时，提供：
// - 异步 I/O（网络、文件）
// - 任务调度（多线程执行器）
// - 定时器
// - 同步原语（用于异步代码的锁、通道等）

// ============================================================================
// 模块声明与导出 - Module Declarations and Exports
// ============================================================================
//
// 【知识点：Rust 模块系统】
// Rust 使用模块系统来组织代码。`mod` 关键字声明一个模块，`pub` 关键字使模块公开可见。
// 模块可以嵌套，形成树状结构。`use` 关键字用于将模块中的项引入当前作用域。
//
// 【知识点：pub use 重导出】
// `pub use` 是重导出（re-export），它允许你以一个更简洁的 API 暴露内部结构。
// 例如，`pub use clients::Client` 让用户可以直接使用 `mini_redis::Client`
// 而不需要知道它实际上在 `clients` 模块中。
//
// 【为什么需要重导出？】
// 1. API 简洁性：用户只需要记住顶层的路径
// 2. 封装性：可以在不改变公共 API 的情况下重构内部结构
// 3. 模块化：内部组织可以保持灵活，同时提供稳定的公共接口

/// 客户端模块 - 包含各种 Redis 客户端的实现
///
/// 【知识点：模块可见性】
/// `pub mod` 使整个模块公开，模块内的所有公开项都可以通过此模块访问。
/// 例如，用户可以：
/// - 使用 `mini_redis::clients::Client` 访问客户端
/// - 或者直接使用重导出的 `mini_redis::Client`
pub mod clients;

/// 重导出三种客户端类型，提供简洁的访问路径
///
/// 【知识点：为什么有三种客户端？】
/// - Client: 标准异步客户端，每个请求独立发送，适合大多数场景
/// - BlockingClient: 阻塞式客户端，在同步环境中使用，内部使用线程池
/// - BufferedClient: 缓冲客户端，批量发送命令以提高吞吐量
///
/// 这种设计展示了 Rust 中针对不同使用场景的 API 设计模式。
pub use clients::{BlockingClient, BufferedClient, Client};

/// 命令模块 - 实现 Redis 支持的各种命令
///
/// 【知识点：命令模式】
/// 每个 Redis 命令都被实现为一个结构体，实现 Command trait。
/// 这种设计允许：
/// 1. 类型安全：每个命令的参数都是强类型的
/// 2. 可扩展性：添加新命令只需要实现 Command trait
/// 3. 统一处理：所有命令都可以统一处理（编码、执行）
pub mod cmd;

/// 重导出 Command trait
///
/// 【知识点：Trait 作为接口】
/// Command trait 定义了所有 Redis 命令的通用行为：
/// - 从帧解析命令
/// - 执行命令
/// - 将命令转换为帧
///
/// 通过重导出，用户可以实现自己的命令（如果需要）。
pub use cmd::Command;

/// 连接模块 - 处理底层的网络连接和帧的读写
///
/// 【知识点：为什么 Connection 是内部模块？】
/// Connection 是对 TcpStream 的封装，处理：
/// - 帧的读取（从字节流解析出完整的帧）
/// - 帧的写入（将帧序列化为字节流）
/// - 缓冲管理（处理不完整的帧）
///
/// 这些细节通常是库内部使用的，所以模块本身是私有的（没有 pub），
/// 但 Connection 结构体是公开的，因为用户可能需要它。
mod connection;

/// 重导出 Connection 结构体
///
/// 【使用场景】
/// 用户可能需要直接使用 Connection 来：
/// - 实现自定义的客户端逻辑
/// - 在更低层次上与服务器交互
/// - 学习 Redis 协议的工作方式
pub use connection::Connection;

/// 帧模块 - Redis 协议帧的表示和处理
///
/// 【知识点：什么是帧（Frame）？】
/// 帧是 Redis 协议的基本单位，代表一个完整的数据单元。
/// Frame 枚举对应 RESP 协议的所有数据类型：
/// - SimpleString: 简单字符串
/// - Error: 错误消息
/// - Integer: 整数
/// - BulkString: 批量字符串（二进制安全）
/// - Array: 数组（用于命令和复杂数据）
/// - Null: 空值
///
/// 【设计意义】
/// Frame 作为中间表示层，分离了协议解析和业务逻辑。
pub mod frame;

/// 重导出 Frame 枚举
///
/// Frame 是最常用的类型之一，重导出后可以直接使用 `mini_redis::Frame`
pub use frame::Frame;

/// 数据库模块 - 内存中的键值存储实现
///
/// 【知识点：内部模块】
/// Db 是私有的，因为：
/// 1. 用户不需要直接操作数据库
/// 2. 通过 Command  trait 抽象了所有操作
/// 3. 可以灵活更改内部实现（如改用持久化存储）
mod db;
use db::Db;
use db::DbDropGuard;

/// 解析模块 - 将字节流解析为命令
///
/// 【知识点：解析器设计】
/// Parse 结构体提供了从帧中提取命令参数的便捷方法。
/// ParseError 枚举定义了各种解析错误。
///
/// 【为什么使用内部模块？】
/// 解析是命令处理的一部分，用户通常直接使用 Command::from_frame
mod parse;
use parse::{Parse, ParseError};

/// 服务器模块 - Redis 服务器的实现
///
/// 【知识点：服务器架构】
/// server 模块实现了完整的 TCP 服务器：
/// - 接受连接
/// - 为每个连接创建任务
/// - 处理命令并返回响应
/// - 管理共享状态（数据库）
///
/// 【为什么是 pub mod？】
/// 用户可能需要：
/// 1. 启动服务器
/// 2. 自定义服务器配置
/// 3. 集成到其他应用中
pub mod server;

/// 关闭模块 - 优雅关闭的处理
///
/// 【知识点：优雅关闭】
/// Shutdown 类型用于：
/// - 接收关闭信号
/// - 通知所有任务停止
/// - 等待任务完成清理
///
/// 【内部实现】
/// 使用 Tokio 的 broadcast 通道实现通知机制。
mod shutdown;
use shutdown::Shutdown;

// ============================================================================
// 常量定义 - Constants
// ============================================================================

/// Redis 服务器默认监听的端口号
///
/// 【知识点：关联常量】
/// 使用常量而不是硬编码的数字，可以：
/// 1. 提高代码可读性
/// 2. 方便修改（只需要改一处）
/// 3. 为使用者提供清晰的 API
///
/// 【为什么是 6379？】
/// 6379 是 Redis 官方默认端口，保持兼容。
/// 如果未指定端口，服务器将使用此默认值。
pub const DEFAULT_PORT: u16 = 6379;

// ============================================================================
// 错误处理 - Error Handling
// ============================================================================
//
// 【知识点：Rust 错误处理概述】
// Rust 使用 Result<T, E> 类型进行错误处理：
// - Ok(T): 操作成功，包含结果值
// - Err(E): 操作失败，包含错误信息
//
// 本模块定义了统一的错误类型，简化函数签名。

/// 大多数函数返回的错误类型
///
/// 【知识点：类型别名（Type Alias）】
/// `type Error = ...` 创建了一个类型别名，它是现有类型的另一个名称。
/// 类型别名不会创建新类型，只是简化书写。
///
/// 例如：
/// ```rust
/// type Kilometers = i32;  // Kilometers 和 i32 是同一个类型
/// let x: i32 = 5;
/// let y: Kilometers = 5;  // x 和 y 可以互相赋值
/// ```
///
/// 【知识点：Box<dyn std::error::Error> 详解】
///
/// 1. `Box<T>`: 堆分配的指针
///    - 在堆上分配内存，返回指向它的指针
///    - 大小确定（固定为指针大小），可以放入 trait object
///    - 所有权由 Box 管理，离开作用域时自动释放
///
/// 2. `dyn Trait`: 动态分发（Dynamic Dispatch）
///    - `dyn std::error::Error` 表示"任何实现了 Error trait 的类型"
///    - 运行时确定具体类型，通过虚表（vtable）调用方法
///    - 类似于其他语言中的接口或抽象基类
///
/// 3. 为什么要用 Box？
///    - trait object 的大小不确定（不同实现大小不同）
///    - Box 提供了一层间接，使大小确定（就是一个指针）
///    - 否则无法放入函数返回类型或变量
///
/// 【知识点：Send + Sync trait bound】
///
/// `+ Send + Sync` 是 trait bound，限制了这个动态类型的附加要求：
///
/// 1. `Send`: 可以安全地在线程间转移所有权
///    - 例如：String 是 Send，Rc 不是 Send
///    - 这是 Rust 并发安全的基础
///
/// 2. `Sync`: 可以安全地在多个线程间共享引用
///    - 例如：&T 是 Send 当且仅当 T 是 Sync
///    - Mutex<T> 是 Sync，Cell<T> 不是 Sync
///
/// 3. 为什么需要它们？
///    - Tokio 是多线程运行时，任务可能在不同线程执行
///    - Error 需要跨越 await 点，可能在线程间移动
///    - 这些 bound 确保错误处理是线程安全的
///
/// 【知识点：动态错误 vs 具体错误类型】
///
/// 使用 `Box<dyn Error>` 的优点：
/// - 灵活性：任何错误都可以转换为它
/// - 简洁：不需要复杂的枚举定义
/// - 易于使用：? 操作符自动转换
///
/// 缺点：
/// - 运行时开销：动态分发
/// - 丢失类型信息：无法精确匹配错误类型
/// - 调试困难：错误信息可能不够详细
///
/// 【性能考虑】
/// 文档提到：在热路径（hot path）中避免装箱。
/// 在 parse 模块中，使用具体的 ParseError 枚举，
/// 因为解析错误是正常执行的一部分（处理不完整的帧）。
/// 只有在需要统一错误类型时才转换为 Box<dyn Error>。
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// mini-redis 操作专用的 Result 类型
///
/// 【知识点：泛型类型别名】
/// `Result<T>` 是 `std::result::Result<T, Error>` 的简写。
/// 这里的 `<T>` 是泛型参数，代表成功时的返回值类型。
///
/// 【使用示例】
/// ```rust,ignore
/// fn get(key: &str) -> Result<String> {
///     // 返回 Ok(String) 或 Err(Error)
/// }
/// ```
///
/// 【为什么定义这个别名？】
/// 1. 代码简洁：不需要重复写错误类型
/// 2. 一致性：整个库使用统一的错误类型
/// 3. 可维护性：更改错误类型只需要改一处
///
/// 【对比标准库的 Result】
/// std::result::Result<T, E> 是泛型，适用于任何错误类型
/// crate::Result<T> 特指使用本模块 Error 类型的 Result
///
/// 【? 操作符的工作方式】
/// 当函数返回 Result<T> 时，可以使用 ? 操作符：
/// ```rust,ignore
/// fn example() -> Result<i32> {
///     let x = may_fail()?;  // 如果 Err，立即返回
///     let y = may_also_fail()?;
///     Ok(x + y)
/// }
/// ```
/// ? 会自动将错误类型转换为 Box<dyn Error>（通过 From trait）。
pub type Result<T> = std::result::Result<T, Error>;

// ============================================================================
// 总结 - Summary
// ============================================================================
//
// 本文件（lib.rs）是库的入口点，主要完成以下任务：
//
// 1. 模块声明和结构组织
//    - 声明各个模块（clients, cmd, frame, server 等）
//    - 决定哪些模块公开，哪些私有
//
// 2. 公共 API 设计
//    - 通过 pub use 重导出常用类型
//    - 提供简洁、一致的访问路径
//
// 3. 错误处理基础设施
//    - 定义统一的 Error 类型
//    - 提供方便的 Result 别名
//
// 4. 常量定义
//    - 默认端口等配置项
//
// 【学习建议】
// - 先阅读 frame 模块，了解 Redis 协议
// - 再看 cmd 模块，了解命令如何解析和执行
// - 然后看 connection，了解网络通信
// - 最后看 server 和 clients，了解整体架构
//
// 【扩展阅读】
// - Tokio 文档：https://tokio.rs/
// - Redis 协议规范：https://redis.io/topics/protocol
// - Rust 异步编程：https://rust-lang.github.io/async-book/
