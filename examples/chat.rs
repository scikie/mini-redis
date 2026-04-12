//! 【文件说明】聊天室客户端示例
//!
//! 本示例计划实现一个简单的聊天室客户端：
//! - 同时处理消息发送和接收（双向通信）
//! - 使用多任务并发（tokio::spawn）
//! - 处理用户输入和服务器消息
//! - 实现简单的消息协议
//!
//! 【设计思路】
//! - 一个任务负责从标准输入读取用户输入并发布到服务器
//! - 另一个任务负责订阅频道并打印收到的消息
//! - 使用 tokio::select! 或 JoinHandle 管理并发任务
//!
//! 【测试步骤】
//! 1. 启动 mini-redis 服务器：
//!     cargo run --bin mini-redis-server
//!
//! 2. 运行聊天客户端：
//!     cargo run --example chat
//!
//! 【当前状态】
//! 此示例尚未实现，仅作为占位符展示示例结构

// 【知识点：Tokio 异步运行时】
// #[tokio::main] 宏将 main 函数转换为异步主函数
// 自动创建 Tokio 运行时环境
#[tokio::main]
async fn main() {
    // 【知识点：未实现标记】
    // unimplemented!() 是一个宏，表示此功能尚未实现
    // 运行时会 panic 并显示 "not yet implemented" 消息
    // 这是 Rust 中用于占位符的标准做法
    //
    // 【预期实现】聊天室客户端应包括：
    // 1. 建立与 Redis 服务器的连接
    // 2. 创建两个并发任务：
    //    - 发送任务：读取 stdin，解析命令，发布消息
    //    - 接收任务：订阅频道，打印收到的消息
    // 3. 使用 tokio::join! 或 select! 管理任务生命周期
    // 4. 实现简单的命令协议（如：join, msg, quit 等）
    //
    // 【示例代码框架】
    // let client = Client::connect("127.0.0.1:6379").await?;
    // 
    // // 发送任务
    // let tx_task = tokio::spawn(async move {
    //     loop {
    //         let input = read_line().await?;
    //         client.publish("chat", input.into()).await?;
    //     }
    // });
    //
    // // 接收任务
    // let rx_task = tokio::spawn(async move {
    //     let mut sub = client.subscribe(vec!["chat".into()]).await?;
    //     while let Some(msg) = sub.next_message().await? {
    //         println!("{}: {:?}", msg.channel, msg.content);
    //     }
    // });
    //
    // tokio::join!(tx_task, rx_task);
    
    unimplemented!();
}
