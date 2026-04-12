// =============================================================================
// 【模块级注释：buffered_client.rs 集成测试模块】
// =============================================================================
// 【测试目的】
// 本模块用于测试 mini-redis 的缓冲客户端（BufferedClient）功能。
// BufferedClient 是对普通 Client 的包装，提供了请求缓冲和并发处理能力。
//
// 【测试类型】
// 这是一个集成测试（Integration Test），测试 BufferedClient 的高级功能。
//
// 【BufferedClient 的核心价值】
// 1. 缓冲（Buffering）：允许多个任务共享同一个客户端连接
// 2. 并发处理：通过消息通道（channel）序列化请求，避免竞态条件
// 3. 简化并发编程：无需为每个任务创建独立连接
//
// 【测试覆盖范围】
// - 基本的键值 GET/SET 操作
// - 缓冲客户端的初始化和使用
// =============================================================================

use mini_redis::{
    clients::{BufferedClient, Client},
    server,
};
use std::net::SocketAddr;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

// =============================================================================
// 【测试用例：缓冲客户端键值操作】
// =============================================================================
// 【知识点：BufferedClient 介绍】
// BufferedClient 是 Client 的包装器，通过内部的消息通道实现请求的
// 序列化处理。它允许多个并发任务通过同一个底层连接发送请求，而
// 不必担心请求的交错或竞态条件。
//
// 【知识点：BufferedClient::buffer() 方法】
// 这是一个构造函数，接收一个普通的 Client 实例，返回 BufferedClient。
// 内部会创建任务和通道来处理请求队列。
//
// 【为什么需要 BufferedClient？】
// 1. Client 的内部状态不是线程安全的（Sync）
// 2. 不能直接将 Client 的引用传递给多个并发任务
// 3. BufferedClient 通过消息传递模式解决了这个问题
//
// 【使用场景】
// - 高并发环境需要共享连接
// - 需要限制同时打开的连接数
// - 简化连接池的实现
// =============================================================================
#[tokio::test]
async fn pool_key_value_get_set() {
    // 启动测试服务器
    let (addr, _) = start_server().await;

    // 【步骤1：创建普通客户端连接】
    let client = Client::connect(addr).await.unwrap();
    
    // 【步骤2：包装为 BufferedClient】
    // BufferedClient::buffer(client) 接收一个 Client 并返回 BufferedClient
    // 内部会启动后台任务来处理请求队列
    let mut client = BufferedClient::buffer(client);

    // 【步骤3：使用 BufferedClient 进行 SET 操作】
    // API 与普通 Client 相同，但内部通过通道发送请求
    client.set("hello", "world".into()).await.unwrap();

    // 【步骤4：使用 BufferedClient 进行 GET 操作】
    let value = client.get("hello").await.unwrap().unwrap();
    assert_eq!(b"world", &value[..])
}

// =============================================================================
// 【辅助函数：启动测试服务器】
// =============================================================================
// 【知识点：start_server 辅助函数】
// 这个辅助函数用于启动测试用的 Redis 服务器。
//
// 【函数功能】
// 1. 绑定 TCP 监听器到本地随机端口（127.0.0.1:0）
// 2. 获取实际分配的 SocketAddr
// 3. 在后台 tokio 任务中启动服务器
// 4. 返回地址和任务句柄
//
// 【为什么选择随机端口？】
// - 避免端口冲突，支持测试并行执行
// - 每个测试使用独立的端口，互不干扰
//
// 【关于 JoinHandle】
// JoinHandle 是 tokio::spawn 返回的任务句柄，可以用来：
// - 等待任务完成（.await）
// - 中止任务（.abort()）
// - 检查任务状态
// 在当前测试中，我们不需要主动管理服务器生命周期，所以句柄未被使用。
// =============================================================================
async fn start_server() -> (SocketAddr, JoinHandle<()>) {
    // 绑定到本地地址，端口 0 表示由操作系统随机分配可用端口
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    
    // 获取实际分配的地址（包含系统分配的端口号）
    let addr = listener.local_addr().unwrap();

    // 在后台任务中启动服务器
    // server::run 接收监听器和关闭信号（Ctrl+C）
    let handle = tokio::spawn(async move { server::run(listener, tokio::signal::ctrl_c()).await });

    // 返回地址和任务句柄
    (addr, handle)
}
