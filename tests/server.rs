// =============================================================================
// 【模块级注释：server.rs 集成测试模块】
// =============================================================================
// 【测试目的】
// 本模块用于测试 mini-redis 服务器的核心功能，包括键值操作、过期时间处理、
// 发布/订阅机制以及错误处理等。通过直接发送原始的 RESP 协议命令来验证
// 服务器的协议解析和响应能力。
//
// 【测试类型】
// 这是一个集成测试（Integration Test），位于 tests/ 目录下。
// 集成测试会编译整个 crate 作为库，并在独立的测试二进制文件中运行。
// 它们测试的是 crate 的公共 API，模拟真实的使用场景。
//
// 【测试组织方式】
// - 每个测试用例使用 #[tokio::test] 宏，表示这是一个异步测试
// - 使用 start_server() 辅助函数启动测试服务器，每个测试独立运行
// - 通过 TCP 连接直接发送 RESP 协议格式的原始字节流
// - 使用 assert_eq! 宏验证服务器返回的字节响应
// =============================================================================

use mini_redis::server;

use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{self, Duration};

// =============================================================================
// 【测试用例：键值GET/SET操作】
// =============================================================================
// 【知识点：基础键值操作测试】
// 这是一个基础的 "hello world" 风格的测试，验证服务器最基本的键值存储功能。
// 测试流程：
//   1. 启动后台服务器任务
//   2. 建立 TCP 客户端连接
//   3. 发送 GET 命令获取不存在的键（应返回 nil）
//   4. 发送 SET 命令设置键值对
//   5. 再次发送 GET 命令获取存在的键（应返回值）
//   6. 关闭连接并验证收到完整响应
//
// 【知识点：RESP协议格式】
// Redis 使用 RESP（REdis Serialization Protocol）协议进行通信：
// - *2\r\n 表示数组，包含2个元素
// - $3\r\nGET\r\n 表示长度为3的批量字符串 "GET"
// - $5\r\nhello\r\n 表示长度为5的批量字符串 "hello"
// - $-1\r\n 表示 nil（不存在的键）
// - +OK\r\n 表示简单字符串 "OK"
// =============================================================================
#[tokio::test]
async fn key_value_get_set() {
    // 【步骤1：启动测试服务器】
    // start_server() 会启动一个监听随机端口的 Redis 服务器
    let addr = start_server().await;

    // 【步骤2：建立TCP连接】
    // 使用 TcpStream::connect 连接到服务器
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // 【步骤3：测试GET不存在的键】
    // 发送 RESP 格式的 GET 命令：*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n
    // 【知识点：write_all 发送命令】
    // 直接发送原始字节流，模拟 Redis 客户端的行为
    stream
        .write_all(b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    // 【步骤4：读取nil响应】
    // 对于不存在的键，Redis 返回 $-1\r\n（长度为-1的批量字符串，表示nil）
    let mut response = [0; 5];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(b"$-1\r\n", &response);

    // 【步骤5：测试SET命令】
    // 发送 RESP 格式的 SET 命令：*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n
    stream
        .write_all(b"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n")
        .await
        .unwrap();

    // 【步骤6：读取OK响应】
    // SET 成功返回 +OK\r\n（简单字符串 OK）
    let mut response = [0; 5];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(b"+OK\r\n", &response);

    // 【步骤7：再次GET已存在的键】
    stream
        .write_all(b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    // 【步骤8：关闭写半连接】
    // shutdown() 关闭连接的写入端，表示客户端不再发送数据
    stream.shutdown().await.unwrap();

    // 【步骤9：读取值响应】
    // 对于存在的键，返回 $5\r\nworld\r\n（长度为5的批量字符串）
    let mut response = [0; 11];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(b"$5\r\nworld\r\n", &response);

    // 【步骤10：验证连接已关闭】
    // read() 返回 0 表示服务器已关闭连接（EOF）
    assert_eq!(0, stream.read(&mut response).await.unwrap());
}

// =============================================================================
// 【测试用例：键值过期时间测试】
// =============================================================================
// 【知识点：时间相关行为测试】
// 这个测试验证带有过期时间的键值对是否会在指定时间后自动过期。
// 关键挑战：时间在测试中是不确定性的来源。
//
// 【知识点：time::pause() - 暂停时间】
// Tokio 提供了 `test-util` 特性标志，允许在测试中暂停时间。
// 调用 time::pause() 后，时间不会自动流逝，必须通过 time::advance() 手动推进。
// 这样可以确定性（deterministically）地控制时间，消除测试的不稳定性。
//
// 【测试流程】
//   1. 暂停 Tokio 的时间系统
//   2. 启动服务器
//   3. SET 一个带有 1 秒过期时间的键
//   4. 立即 GET，验证值存在
//   5. 推进时间 1 秒（time::advance）
//   6. 再次 GET，验证键已过期（返回 nil）
// =============================================================================
#[tokio::test]
async fn key_value_timeout() {
    // 【知识点：time::pause() 暂停时间】
    // 暂停 Tokio 的时间推进，使测试可以精确控制时间的流逝
    tokio::time::pause();

    let addr = start_server().await;

    // 建立 TCP 连接
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // 【知识点：带过期时间的SET命令】
    // RESP 格式：*5\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n+EX\r\n:1\r\n
    // - *5 表示数组有5个元素
    // - +EX 是简单字符串 "EX"（过期选项）
    // - :1\r\n 是整数 1（表示1秒）
    stream
        .write_all(
            b"*5\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n\
                     +EX\r\n:1\r\n",
        )
        .await
        .unwrap();

    let mut response = [0; 5];

    // 读取 OK 响应
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(b"+OK\r\n", &response);

    // 【验证1】立即 GET，值应该存在
    stream
        .write_all(b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    // 读取 "world" 响应
    let mut response = [0; 11];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(b"$5\r\nworld\r\n", &response);

    // 【知识点：time::advance() 推进时间】
    // 手动将时间向前推进 1 秒，模拟键的过期
    // 在时间暂停模式下，这不会阻塞，而是立即改变内部时间状态
    time::advance(Duration::from_secs(1)).await;

    // 【验证2】键已过期，GET 应返回 nil
    stream
        .write_all(b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    // 读取 nil 响应
    let mut response = [0; 5];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(b"$-1\r\n", &response);
}

// =============================================================================
// 【测试用例：发布/订阅基本功能】
// =============================================================================
// 【知识点：Pub/Sub 发布订阅模式】
// Redis 支持发布/订阅（Publish/Subscribe）模式，允许客户端订阅频道并接收消息。
// 这个测试验证：
//   1. 向没有订阅者的频道发布消息（返回0）
//   2. 创建订阅者，订阅特定频道
//   3. 向有订阅者的频道发布消息（返回订阅者数量）
//   4. 多个订阅者的情况
//   5. 订阅者只收到自己订阅频道的消息
//
// 【知识点：PUBLISH 命令返回值】
// PUBLISH 命令返回接收到消息的订阅者数量（整数）
// - :0\r\n 表示没有订阅者
// - :1\r\n 表示有1个订阅者
// - :2\r\n 表示有2个订阅者
// =============================================================================
#[tokio::test]
async fn pub_sub() {
    let addr = start_server().await;

    // 创建发布者连接
    let mut publisher = TcpStream::connect(addr).await.unwrap();

    // 【场景1：向没有订阅者的频道发布消息】
    // PUBLISH hello world - 应该返回 :0\r\n（0个订阅者）
    publisher
        .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$5\r\nhello\r\n$5\r\nworld\r\n")
        .await
        .unwrap();

    let mut response = [0; 4];
    publisher.read_exact(&mut response).await.unwrap();
    assert_eq!(b":0\r\n", &response);

    // 【场景2：创建订阅者 sub1，只订阅 "hello" 频道】
    let mut sub1 = TcpStream::connect(addr).await.unwrap();
    sub1.write_all(b"*2\r\n$9\r\nSUBSCRIBE\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    // 【知识点：SUBSCRIBE 响应格式】
    // 订阅成功返回数组：*3\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n:1\r\n
    // 格式为：["subscribe", 频道名, 当前订阅的频道数]
    let mut response = [0; 34];
    sub1.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n:1\r\n"[..],
        &response[..]
    );

    // 【场景3：向有1个订阅者的频道发布消息】
    publisher
        .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$5\r\nhello\r\n$5\r\nworld\r\n")
        .await
        .unwrap();

    let mut response = [0; 4];
    publisher.read_exact(&mut response).await.unwrap();
    assert_eq!(b":1\r\n", &response);  // 返回1个订阅者

    // 【知识点：MESSAGE 消息格式】
    // 订阅者收到的消息格式：*3\r\n$7\r\nmessage\r\n$5\r\nhello\r\n$5\r\nworld\r\n
    // 格式为：["message", 频道名, 消息内容]
    let mut response = [0; 39];
    sub1.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$7\r\nmessage\r\n$5\r\nhello\r\n$5\r\nworld\r\n"[..],
        &response[..]
    );

    // 【场景4：创建第二个订阅者 sub2，订阅 "hello" 和 "foo" 两个频道】
    let mut sub2 = TcpStream::connect(addr).await.unwrap();
    sub2.write_all(b"*3\r\n$9\r\nSUBSCRIBE\r\n$5\r\nhello\r\n$3\r\nfoo\r\n")
        .await
        .unwrap();

    // sub2 会收到两个订阅确认
    let mut response = [0; 34];
    sub2.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n:1\r\n"[..],
        &response[..]
    );
    let mut response = [0; 32];
    sub2.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$9\r\nsubscribe\r\n$3\r\nfoo\r\n:2\r\n"[..],
        &response[..]
    );

    // 【场景5：向 "hello" 发布消息，现在有2个订阅者】
    publisher
        .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$5\r\nhello\r\n$5\r\njazzy\r\n")
        .await
        .unwrap();

    let mut response = [0; 4];
    publisher.read_exact(&mut response).await.unwrap();
    assert_eq!(b":2\r\n", &response);  // 返回2个订阅者

    // 【场景6：向 "foo" 发布消息，只有 sub2 订阅了该频道】
    publisher
        .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$3\r\nfoo\r\n$3\r\nbar\r\n")
        .await
        .unwrap();

    let mut response = [0; 4];
    publisher.read_exact(&mut response).await.unwrap();
    assert_eq!(b":1\r\n", &response);  // 只有1个订阅者

    // 【验证】sub1 收到 "hello" 频道的消息
    let mut response = [0; 39];
    sub1.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$7\r\nmessage\r\n$5\r\nhello\r\n$5\r\njazzy\r\n"[..],
        &response[..]
    );

    // 【验证】sub2 也收到 "hello" 频道的消息
    let mut response = [0; 39];
    sub2.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$7\r\nmessage\r\n$5\r\nhello\r\n$5\r\njazzy\r\n"[..],
        &response[..]
    );

    // 【验证】sub1 没有收到 "foo" 频道的消息（使用超时检测）
    // time::timeout 会在指定时间内没有数据到达时返回 Err
    let mut response = [0; 1];
    time::timeout(Duration::from_millis(100), sub1.read(&mut response))
        .await
        .unwrap_err();

    // 【验证】sub2 收到 "foo" 频道的消息
    let mut response = [0; 35];
    sub2.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$7\r\nmessage\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"[..],
        &response[..]
    );
}

// =============================================================================
// 【测试用例：管理订阅状态】
// =============================================================================
// 【知识点：UNSUBSCRIBE 取消订阅】
// 这个测试验证客户端可以动态管理订阅：
//   1. 订阅频道
//   2. 增加新的订阅
//   3. 取消特定频道的订阅
//   4. 取消所有订阅
//   5. 验证取消订阅后不再收到该频道的消息
// =============================================================================
#[tokio::test]
async fn manage_subscription() {
    let addr = start_server().await;

    let mut publisher = TcpStream::connect(addr).await.unwrap();

    // 创建订阅者
    let mut sub = TcpStream::connect(addr).await.unwrap();
    sub.write_all(b"*2\r\n$9\r\nSUBSCRIBE\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    // 读取订阅确认
    let mut response = [0; 34];
    sub.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n:1\r\n"[..],
        &response[..]
    );

    // 【操作1：增加订阅 "foo" 频道】
    sub.write_all(b"*2\r\n$9\r\nSUBSCRIBE\r\n$3\r\nfoo\r\n")
        .await
        .unwrap();

    let mut response = [0; 32];
    sub.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$9\r\nsubscribe\r\n$3\r\nfoo\r\n:2\r\n"[..],
        &response[..]
    );

    // 【操作2：取消订阅 "hello" 频道】
    sub.write_all(b"*2\r\n$11\r\nUNSUBSCRIBE\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    // 【知识点：UNSUBSCRIBE 响应格式】
    // 取消订阅返回：["unsubscribe", 频道名, 剩余订阅的频道数]
    let mut response = [0; 37];
    sub.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$11\r\nunsubscribe\r\n$5\r\nhello\r\n:1\r\n"[..],
        &response[..]
    );

    // 【验证】向 "hello" 发布消息，订阅者不应收到（已取消订阅）
    publisher
        .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$5\r\nhello\r\n$5\r\nworld\r\n")
        .await
        .unwrap();
    let mut response = [0; 4];
    publisher.read_exact(&mut response).await.unwrap();
    assert_eq!(b":0\r\n", &response);  // 0个订阅者

    // 【验证】向 "foo" 发布消息，订阅者应该收到
    publisher
        .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$3\r\nfoo\r\n$3\r\nbar\r\n")
        .await
        .unwrap();
    let mut response = [0; 4];
    publisher.read_exact(&mut response).await.unwrap();
    assert_eq!(b":1\r\n", &response);  // 1个订阅者

    // 验证收到 "foo" 频道的消息
    let mut response = [0; 35];
    sub.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$7\r\nmessage\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"[..],
        &response[..]
    );

    // 【验证】没有更多消息
    let mut response = [0; 1];
    time::timeout(Duration::from_millis(100), sub.read(&mut response))
        .await
        .unwrap_err();

    // 【操作3：取消所有订阅（不带频道名参数）】
    sub.write_all(b"*1\r\n$11\r\nunsubscribe\r\n")
        .await
        .unwrap();

    let mut response = [0; 35];
    sub.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$11\r\nunsubscribe\r\n$3\r\nfoo\r\n:0\r\n"[..],
        &response[..]
    );
}

// =============================================================================
// 【测试用例：未知命令错误】
// =============================================================================
// 【知识点：错误响应处理】
// 当客户端发送服务器不认识的命令时，服务器应返回错误响应。
// 错误响应格式：-ERR 错误信息\r\n（以 - 开头的简单错误字符串）
// =============================================================================
#[tokio::test]
async fn send_error_unknown_command() {
    let addr = start_server().await;

    // 建立连接
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // 发送不存在的命令 "FOO"
    stream
        .write_all(b"*2\r\n$3\r\nFOO\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    let mut response = [0; 28];
    stream.read_exact(&mut response).await.unwrap();

    // 验证返回错误信息
    assert_eq!(b"-ERR unknown command 'foo'\r\n", &response);
}

// =============================================================================
// 【测试用例：订阅状态下的命令限制】
// =============================================================================
// 【知识点：发布/订阅模式的状态限制】
// 在 Redis 中，一旦客户端进入订阅模式（执行了 SUBSCRIBE），
// 它只能执行订阅相关的命令（SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE）。
// 尝试执行 GET/SET 等普通命令应该返回错误。
// =============================================================================
#[tokio::test]
async fn send_error_get_set_after_subscribe() {
    let addr = start_server().await;

    let mut stream = TcpStream::connect(addr).await.unwrap();

    // 首先发送 SUBSCRIBE 命令进入订阅模式
    stream
        .write_all(b"*2\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    let mut response = [0; 34];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(
        &b"*3\r\n$9\r\nsubscribe\r\n$5\r\nhello\r\n:1\r\n"[..],
        &response[..]
    );

    // 尝试发送 SET 命令（在订阅模式下不允许）
    stream
        .write_all(b"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n")
        .await
        .unwrap();

    let mut response = [0; 28];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(b"-ERR unknown command 'set'\r\n", &response);

    // 尝试发送 GET 命令（在订阅模式下不允许）
    stream
        .write_all(b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n")
        .await
        .unwrap();

    let mut response = [0; 28];
    stream.read_exact(&mut response).await.unwrap();
    assert_eq!(b"-ERR unknown command 'get'\r\n", &response);
}

// =============================================================================
// 【辅助函数：启动测试服务器】
// =============================================================================
// 【知识点：start_server 辅助函数】
// 这是一个异步辅助函数，用于在每个测试用例中启动一个独立的 Redis 服务器实例。
//
// 【功能说明】
// 1. 绑定到 "127.0.0.1:0" - 使用 0 作为端口表示让操作系统分配一个随机可用端口
// 2. 通过 local_addr() 获取实际分配的地址和端口
// 3. 使用 tokio::spawn 在后台任务中运行服务器
// 4. 返回 SocketAddr 供测试代码连接使用
//
// 【知识点：随机端口选择】
// "127.0.0.1:0" 中的 0 表示 ephemeral port（临时端口）。
// 操作系统会从可用的临时端口范围内分配一个未被使用的端口。
// 这样可以避免端口冲突，支持测试的并行执行。
//
// 【知识点：tokio::spawn 运行服务器】
// tokio::spawn 创建一个新的异步任务，在后台运行服务器。
// 服务器会在独立的任务中运行，不会阻塞测试代码的执行。
// 当测试结束时，任务会自动被丢弃。
//
// 【知识点：优雅关闭处理】
// server::run 的第二个参数是 tokio::signal::ctrl_c()，
// 它会监听 Ctrl+C 信号来触发服务器的优雅关闭。
// 在测试中，当测试结束时，关联的任务会被丢弃，服务器随之停止。
// =============================================================================
async fn start_server() -> SocketAddr {
    // 绑定到本地地址，端口为0表示让系统随机分配
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    // 获取实际分配的地址（包含端口号）
    let addr = listener.local_addr().unwrap();

    // 在后台任务中启动服务器
    // tokio::signal::ctrl_c() 提供关闭信号处理
    tokio::spawn(async move { server::run(listener, tokio::signal::ctrl_c()).await });

    // 返回地址供测试使用
    addr
}
