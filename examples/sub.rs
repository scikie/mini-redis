//! 【文件说明】Redis 订阅（Subscribe）消息示例
//!
//! 本示例展示如何使用 mini-redis 客户端订阅频道并接收消息：
//! - 连接到 mini-redis 服务器
//! - 订阅一个或多个频道
//! - 使用消息流（Stream）异步接收消息
//!
//! 【Pub/Sub 核心概念】
//! - 订阅者连接到服务器并声明感兴趣的频道
//! - 服务器维护频道到订阅者的映射
//! - 有新消息发布时，服务器将消息推送给所有订阅者
//! - 订阅是实时的，先发布再订阅的消息无法收到
//!
//! 【测试步骤】
//! 1. 启动 mini-redis 服务器：
//!     cargo run --bin mini-redis-server
//!
//! 2. 在一个终端启动订阅者（本示例）：
//!     cargo run --example sub
//!
//! 3. 在另一个终端运行发布者：
//!     cargo run --example pub

// 【知识点：Rust 2018 Edition 警告】
// 启用 Rust 2018 版本的惯用法警告
#![warn(rust_2018_idioms)]

// 【知识点：模块导入】
// 从 mini_redis 库中导入客户端模块和 Result 类型
use mini_redis::{clients::Client, Result};

// 【知识点：Tokio 异步运行时】
// #[tokio::main] 宏标记异步主函数
#[tokio::main]
pub async fn main() -> Result<()> {
    // 【知识点：建立连接】
    // 创建与 Redis 服务器的 TCP 连接
    // 注意：订阅者 client 不需要 mut，因为 subscribe 会消耗所有权
    let client = Client::connect("127.0.0.1:6379").await?;

    // 【知识点：SUBSCRIBE 命令】
    // subscribe 方法订阅指定频道：
    // - 参数是一个字符串向量，可以订阅多个频道
    // - vec!["foo".into()] 创建只有一个元素 "foo" 的向量
    // - .into() 将 &str 转换为 String
    //
    // 【Subscriber 类型说明】
    // subscribe 返回 Subscriber 实例，这是一个消息流
    // Subscriber 实现了消息迭代器，可以不断接收新消息
    // 注意：一旦订阅，原 Client 实例不能再用于其他命令
    let mut subscriber = client.subscribe(vec!["foo".into()]).await?;

    // 【知识点：消息接收循环】
    // next_message() 是异步方法，等待并返回下一条消息
    // 返回类型是 Result<Option<Message>>：
    // - Some(msg): 收到消息
    // - None: 订阅被关闭或出现错误
    //
    // 【if let 模式匹配】
    // 使用 if let 解构 Some(msg)，只在成功时执行代码块
    // 这比 match 更简洁，适用于只关心一种模式的情况
    if let Some(msg) = subscriber.next_message().await? {
        // 【知识点：消息结构】
        // Message 结构体包含两个字段：
        // - channel: 消息来自哪个频道（String）
        // - content: 消息内容（Bytes）
        // {:?} 使用 Debug trait 打印详细内容
        println!(
            "got message from the channel: {}; message = {:?}",
            msg.channel, msg.content
        );
    }

    // 【知识点：程序结束】
    // 本示例只接收一条消息就退出
    // 实际应用中通常使用 while let 循环持续接收消息
    Ok(())
}
