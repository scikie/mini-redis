//! 【文件说明】Redis 发布（Publish）消息示例
//!
//! 本示例展示如何使用 mini-redis 客户端发布消息：
//! - 连接到 mini-redis 服务器
//! - 向指定频道（channel）发布消息
//! - 理解发布-订阅（Pub/Sub）模式的基本概念
//!
//! 【Pub/Sub 模式说明】
//! - 发布者（Publisher）：发送消息到频道，不关心谁接收
//! - 订阅者（Subscriber）：监听特定频道，接收所有发布到该频道的消息
//! - 频道（Channel）：消息的分类主题，类似消息队列中的主题
//!
//! 【测试步骤】
//! 1. 启动 mini-redis 服务器：
//!     cargo run --bin mini-redis-server
//!
//! 2. 在一个终端启动订阅者：
//!     cargo run --example sub
//!
//! 3. 在另一个终端运行发布者（本示例）：
//!     cargo run --example pub

// 【知识点：Rust 2018 Edition 警告】
// 启用 Rust 2018 版本的惯用法警告
#![warn(rust_2018_idioms)]

// 【知识点：模块导入】
// 从 mini_redis 库中导入客户端模块和 Result 类型
use mini_redis::{clients::Client, Result};

// 【知识点：Tokio 异步运行时】
// #[tokio::main] 宏标记异步主函数
// async fn 表示这是一个异步函数，可以包含 .await 调用
#[tokio::main]
async fn main() -> Result<()> {
    // 【知识点：建立连接】
    // 创建与 Redis 服务器的 TCP 连接
    // 127.0.0.1:6379 是本地服务器地址
    // await? 等待连接建立，失败时立即返回错误
    let mut client = Client::connect("127.0.0.1:6379").await?;

    // 【知识点：PUBLISH 命令】
    // publish 方法向指定频道发送消息：
    // - 第一个参数 "foo" 是频道名称（channel）
    // - 第二个参数 "bar".into() 是消息内容，转换为 Bytes 类型
    // 
    // 【返回值说明】
    // publish 返回接收到此消息的订阅者数量
    // 如果没有订阅者，返回 0；有 N 个订阅者，返回 N
    // 这体现了 Pub/Sub 的解耦特性：发布者不知道也不关心订阅者
    client.publish("foo", "bar".into()).await?;

    // 【知识点：程序结束】
    // 消息发布完成后，连接会自动关闭
    // 返回 Ok 表示发布成功
    Ok(())
}
