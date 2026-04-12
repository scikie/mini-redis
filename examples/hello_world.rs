//! 【文件说明】Hello world 服务器客户端示例
//!
//! 本示例展示 mini-redis 客户端最基本的使用方式：
//! - 连接到 mini-redis 服务器
//! - 使用 SET 命令存储键值对
//! - 使用 GET 命令获取键值
//!
//! 【测试步骤】
//! 1. 首先启动 mini-redis 服务器：
//!     cargo run --bin mini-redis-server
//!
//! 2. 然后在另一个终端运行此示例：
//!     cargo run --example hello_world

// 【知识点：Rust 2018 Edition 警告】
// 启用 Rust 2018 版本的惯用法警告，帮助开发者遵循现代 Rust 最佳实践
#![warn(rust_2018_idioms)]

// 【知识点：模块导入】
// 从 mini_redis 库中导入客户端模块和 Result 类型
// - Client: 用于与 Redis 服务器建立连接和发送命令
// - Result: mini_redis 定义的结果类型，用于错误处理
use mini_redis::{clients::Client, Result};

// 【知识点：Tokio 异步运行时】
// #[tokio::main] 宏将 main 函数转换为异步函数
// 它会自动创建 Tokio 运行时并运行异步代码
// 这是使用 Tokio 编写异步应用程序的标准入口点
#[tokio::main]
pub async fn main() -> Result<()> {
    // 【知识点：异步连接】
    // Client::connect 是异步函数，返回一个 Future
    // .await 等待连接完成，如果服务器未运行会返回错误
    // "127.0.0.1:6379" 是 Redis 的标准默认端口
    // mut 关键字表示 client 是可变的，因为某些操作需要修改客户端状态
    let mut client = Client::connect("127.0.0.1:6379").await?;

    // 【知识点：SET 命令】
    // set 方法存储键值对：
    // - "hello" 是键（key）
    // - "world".into() 将字符串转换为 Bytes 类型，这是 mini-redis 使用的二进制数据类型
    // .await? 等待操作完成并传播可能的错误
    client.set("hello", "world".into()).await?;

    // 【知识点：GET 命令】
    // get 方法根据键获取值，返回 Option<Bytes>
    // - Some(Bytes) 表示键存在
    // - None 表示键不存在
    let result = client.get("hello").await?;

    // 【知识点：调试输出】
    // println! 宏用于控制台输出
    // is_some() 检查 Option 是否为 Some 变体
    // {:?} 使用 Debug trait 格式化输出
    println!("got value from the server; success={:?}", result.is_some());

    // 【知识点：错误处理】
    // 返回 Ok(()) 表示程序成功完成
    // () 是单元类型，表示没有有意义的返回值
    Ok(())
}
