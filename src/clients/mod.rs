// 【知识点：模块级文档注释】
// 该模块提供了三种不同用途的Redis客户端实现，以满足不同的使用场景：
//
// 1. Client (client.rs) - 异步客户端
//    - 基础的Tokio异步Redis客户端
//    - 适用于纯异步应用程序
//    - 提供最高性能和最低延迟
//
// 2. BlockingClient (blocking_client.rs) - 阻塞客户端
//    - 为同步环境提供的阻塞式Redis客户端
//    - 内部使用Tokio运行时包装异步Client
//    - 适用于无法使用async/await的传统同步代码
//
// 3. BufferedClient (buffered_client.rs) - 缓冲客户端
//    - 支持多任务并发访问的Redis客户端
//    - 使用生产者-消费者模式通过mpsc通道缓冲请求
//    - 适用于需要从多个Tokio任务同时访问Redis的场景
//
// 【知识点：为什么需要三种客户端】
// 不同的应用场景需要不同的客户端设计：
// - 纯异步应用直接使用 Client 获得最佳性能
// - 遗留的同步代码使用 BlockingClient 无需重构
// - 高并发场景使用 BufferedClient 避免连接竞争

// 【知识点：模块声明与私有性】
// 使用 mod 关键字声明子模块，默认情况下模块是私有的
// 这些模块的具体实现在各自的文件中
mod client;

// 【知识点：pub use 重导出】
// pub use 将内部模块的公开项重导出到当前模块级别
// 这样用户可以直接使用 clients::Client 而不是 clients::client::Client
// 这是一种封装和简化API设计的常用模式
pub use client::{Client, Message, Subscriber};

mod blocking_client;
pub use blocking_client::BlockingClient;

mod buffered_client;
pub use buffered_client::BufferedClient;
