// =============================================================================
// 【模块级注释：client.rs 集成测试模块】
// =============================================================================
// 【测试目的】
// 本模块用于测试 mini-redis 客户端库（Client）的各种 API 使用方式。
// 与 server.rs 直接发送原始 RESP 协议不同，这里使用高级的 Client API
// 来进行操作，更接近实际应用程序的使用方式。
//
// 【测试类型】
// 这是一个集成测试（Integration Test），测试客户端与服务器的交互。
// 测试通过客户端 API 而非原始协议来操作，验证客户端库的正确性。
//
// 【测试覆盖范围】
// - PING 命令（带消息和不带消息）
// - GET/SET 键值操作
// - 发布/订阅模式（单频道和多频道）
// - 取消订阅功能
//
// 【测试组织方式】
// - 每个测试用例都是独立的异步函数，使用 #[tokio::test] 宏
// - 使用 start_server() 启动测试服务器，返回地址和任务句柄
// - 使用 Client::connect() 建立客户端连接
// - 使用客户端的高级 API（而非原始字节流）进行测试
// =============================================================================

use mini_redis::{clients::Client, server};
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

// =============================================================================
// 【测试用例：PING 命令（无消息）】
// =============================================================================
// 【知识点：PING 命令】
// PING 是 Redis 的健康检查命令：
// - 不带参数时返回 "PONG"
// - 带参数时返回参数内容
//
// 【测试场景】
// 验证客户端的 ping(None) API 在不提供消息时返回 "PONG"。
// =============================================================================
#[tokio::test]
async fn ping_pong_without_message() {
    // 启动服务器，获取地址和句柄（虽然句柄在此测试中未使用）
    let (addr, _) = start_server().await;
    
    // 【知识点：Client::connect()】
    // 使用客户端库的 connect 方法建立与服务器的连接
    // 这是一个高级 API，封装了 TCP 连接和协议握手
    let mut client = Client::connect(addr).await.unwrap();

    // 发送 PING 命令，不带消息
    let pong = client.ping(None).await.unwrap();
    
    // 验证返回 "PONG"
    assert_eq!(b"PONG", &pong[..]);
}

// =============================================================================
// 【测试用例：PING 命令（带消息）】
// =============================================================================
// 【测试场景】
// 验证客户端的 ping(Some(msg)) API 在提供消息时返回该消息。
// 测试中使用了中文字符串 "你好世界" 来验证 Unicode 支持。
// =============================================================================
#[tokio::test]
async fn ping_pong_with_message() {
    let (addr, _) = start_server().await;
    let mut client = Client::connect(addr).await.unwrap();

    // 发送 PING 命令，带中文字符串消息
    let pong = client.ping(Some("你好世界".into())).await.unwrap();
    
    // 验证返回的消息与发送的一致
    assert_eq!("你好世界".as_bytes(), &pong[..]);
}

// =============================================================================
// 【测试用例：键值 GET/SET 操作】
// =============================================================================
// 【知识点：客户端 API 使用】
// 这是一个基础的 "hello world" 风格测试，展示如何使用客户端 API：
// - client.set(key, value) - 设置键值对，value 是 Bytes 类型
// - client.get(key) - 获取键的值，返回 Option<Bytes>
//
// 【测试流程】
//   1. 连接到服务器
//   2. 使用 set() 设置键值对
//   3. 使用 get() 获取值并验证
// =============================================================================
#[tokio::test]
async fn key_value_get_set() {
    let (addr, _) = start_server().await;

    let mut client = Client::connect(addr).await.unwrap();
    
    // 【知识点：Bytes 类型】
    // .into() 将字符串转换为 Bytes 类型，这是 mini-redis 使用的字节容器
    // Bytes 是线程安全的引用计数字节串，适合在网络编程中使用
    client.set("hello", "world".into()).await.unwrap();

    // get() 返回 Result<Option<Bytes>>
    // - Ok(Some(bytes)) - 键存在
    // - Ok(None) - 键不存在
    // - Err(e) - 发生错误
    let value = client.get("hello").await.unwrap().unwrap();
    assert_eq!(b"world", &value[..])
}

// =============================================================================
// 【测试用例：单频道订阅】
// =============================================================================
// 【知识点：发布/订阅客户端 API】
// 这个测试展示如何使用客户端 API 实现发布/订阅模式：
// - client.subscribe(channels) - 订阅一个或多个频道，返回 Subscriber
// - subscriber.next_message() - 阻塞等待下一条消息
// - client.publish(channel, message) - 向频道发布消息
//
// 【测试场景】
// 创建一个订阅者订阅 "hello" 频道，然后在另一个任务中发布消息，
// 验证订阅者能正确接收到消息。
// =============================================================================
#[tokio::test]
async fn receive_message_subscribed_channel() {
    let (addr, _) = start_server().await;

    let client = Client::connect(addr).await.unwrap();
    
    // 【知识点：subscribe() 方法】
    // subscribe 接收频道名称的 Vec<String>，返回 Subscriber 对象
    // Subscriber 用于接收订阅频道的消息
    let mut subscriber = client.subscribe(vec!["hello".into()]).await.unwrap();

    // 【知识点：tokio::spawn 并发发布】
    // 在单独的异步任务中发布消息，模拟另一个客户端的行为
    // 这样可以测试真正的异步消息传递
    tokio::spawn(async move {
        let mut client = Client::connect(addr).await.unwrap();
        client.publish("hello", "world".into()).await.unwrap()
    });

    // 【知识点：next_message()】
    // 阻塞等待并返回下一条消息，返回 Result<Option<Message>>
    // Message 结构体包含 channel（频道名）和 content（内容）字段
    let message = subscriber.next_message().await.unwrap().unwrap();
    assert_eq!("hello", &message.channel);
    assert_eq!(b"world", &message.content[..])
}

// =============================================================================
// 【测试用例：多频道订阅】
// =============================================================================
// 【测试场景】
// 验证一个订阅者可以同时订阅多个频道，并正确接收来自不同频道的消息。
// 订阅者订阅 "hello" 和 "world" 两个频道，然后分别向这两个频道发布消息。
// =============================================================================
#[tokio::test]
async fn receive_message_multiple_subscribed_channels() {
    let (addr, _) = start_server().await;

    let client = Client::connect(addr).await.unwrap();
    
    // 订阅两个频道
    let mut subscriber = client
        .subscribe(vec!["hello".into(), "world".into()])
        .await
        .unwrap();

    // 向 "hello" 频道发布消息
    tokio::spawn(async move {
        let mut client = Client::connect(addr).await.unwrap();
        client.publish("hello", "world".into()).await.unwrap()
    });

    // 接收 "hello" 频道的消息
    let message1 = subscriber.next_message().await.unwrap().unwrap();
    assert_eq!("hello", &message1.channel);
    assert_eq!(b"world", &message1.content[..]);

    // 向 "world" 频道发布消息
    tokio::spawn(async move {
        // 注意：这里需要重新连接，因为之前的 client 已被移动
        let mut client = Client::connect(addr).await.unwrap();
        client.publish("world", "howdy?".into()).await.unwrap()
    });

    // 接收 "world" 频道的消息
    let message2 = subscriber.next_message().await.unwrap().unwrap();
    assert_eq!("world", &message2.channel);
    assert_eq!(b"howdy?", &message2.content[..])
}

// =============================================================================
// 【测试用例：取消订阅所有频道】
// =============================================================================
// 【知识点：unsubscribe() API】
// 这个测试验证客户端可以取消订阅所有已订阅的频道。
// 当传入空数组时，unsubscribe 会取消所有当前订阅的频道。
//
// 【知识点：get_subscribed() 方法】
// Subscriber 提供 get_subscribed() 方法返回当前订阅的频道列表，
// 可用于验证取消订阅操作是否成功。
// =============================================================================
#[tokio::test]
async fn unsubscribes_from_channels() {
    let (addr, _) = start_server().await;

    let client = Client::connect(addr).await.unwrap();
    let mut subscriber = client
        .subscribe(vec!["hello".into(), "world".into()])
        .await
        .unwrap();

    // 【知识点：unsubscribe(&[]) 取消所有订阅】
    // 传入空数组表示取消所有当前订阅的频道
    subscriber.unsubscribe(&[]).await.unwrap();
    
    // 验证订阅列表为空
    assert_eq!(subscriber.get_subscribed().len(), 0);
}

// =============================================================================
// 【辅助函数：启动测试服务器】
// =============================================================================
// 【知识点：start_server 辅助函数】
// 这个辅助函数启动测试服务器并返回地址和任务句柄。
//
// 【与 server.rs 的区别】
// - 返回 (SocketAddr, JoinHandle<()>) 元组，包含任务句柄
// - 任务句柄可用于等待服务器完成或检查任务状态
// - 虽然在当前测试中未使用句柄，但提供了更大的灵活性
//
// 【参数说明】
// - "127.0.0.1:0" - 绑定到本地地址，端口 0 表示随机分配
// - tokio::signal::ctrl_c() - 提供优雅关闭信号处理
//
// 【返回值】
// - SocketAddr - 服务器的实际地址（包含分配的端口）
// - JoinHandle<()> - 后台任务的句柄，可用于管理任务生命周期
// =============================================================================
async fn start_server() -> (SocketAddr, JoinHandle<()>) {
    // 绑定到随机端口
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // 在后台启动服务器任务
    let handle = tokio::spawn(async move { server::run(listener, tokio::signal::ctrl_c()).await });

    // 返回地址和任务句柄
    (addr, handle)
}
