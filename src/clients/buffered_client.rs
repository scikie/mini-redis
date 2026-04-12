// 【知识点：缓冲客户端的设计目的】
// BufferedClient 是为了解决异步Redis客户端在高并发场景下的一个问题：
// 原始的 Client 需要 &mut self，这意味着同一时间只能有一个任务使用连接。
//
// 当多个Tokio任务需要同时访问Redis时，我们有几种选择：
// 1. 每个任务创建自己的连接 - 连接数过多，资源浪费
// 2. 使用互斥锁（Mutex）共享连接 - 任务间串行执行，性能瓶颈
// 3. 使用缓冲客户端 - 通过消息队列批量处理请求，提高吞吐量
//
// 缓冲客户端的优势：
// - 多个任务可以并发提交请求（通过克隆BufferedClient）
// - 单个连接顺序执行命令，避免竞争
// - 天然支持请求排队，削峰填谷

use crate::clients::Client;
use crate::Result;

use bytes::Bytes;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::sync::oneshot;

// 【知识点：命令枚举】
// 使用枚举来统一表示所有可能的Redis命令。
// 这是Rust中实现多态的一种方式，比使用trait对象更高效。
// 目前只支持 Get 和 Set 两个基本命令。
// Enum used to message pass the requested command from the `BufferedClient` handle
#[derive(Debug)]
enum Command {
    Get(String),
    Set(String, Bytes),
}

// 【知识点：mpsc 通道消息类型】
// Message 是一个元组类型，包含：
// - Command: 要执行的Redis命令
// - oneshot::Sender: 用于将响应发送回调用者的通道
//
// 【知识点：为什么使用 oneshot】
// oneshot 是一种特殊的通道，只能发送一个值然后自动关闭。
// 非常适合请求-响应模式：
// - 每个请求创建一个oneshot
// - 响应通过oneshot发送回调用者
// - 发送后通道自动关闭，资源自动回收
//
// 【知识点：Send 和 'static bound】
// 在异步任务间传递的数据必须满足两个约束：
// 1. Send: 数据可以安全地在线程间转移所有权
//    - 因为Tokio的任务可能在不同线程上执行
//    - 非Send类型（如Rc）不能用于跨任务通信
// 2. 'static: 数据的生命周期不受外部引用限制
//    - 因为异步任务可能存活任意长时间
//    - 编译器无法确定任务何时完成
//
// 这里的 Result<Option<Bytes>> 满足这些约束，因此可以安全传递。

// Message type sent over the channel to the connection task.
//
// `Command` is the command to forward to the connection.
//
// `oneshot::Sender` is a channel type that sends a **single** value. It is used
// here to send the response received from the connection back to the original
// requester.
type Message = (Command, oneshot::Sender<Result<Option<Bytes>>>);

/// Receive commands sent through the channel and forward them to client. The
/// response is returned back to the caller via a `oneshot`.

// 【知识点：生产者-消费者模式】
// 这是典型的生产者-消费者模式实现：
// - 生产者：多个BufferedClient克隆，通过tx发送命令
// - 消费者：单个后台任务，通过rx接收命令并执行
// - 队列：有界通道（buffer大小为32），用于解耦生产和消费
//
// 这种模式的好处：
// 1. 解耦：生产者不需要知道消费者的状态
// 2. 缓冲：请求可以排队，消费者按能力处理
// 3. 并发：多个生产者可以并发提交，消费者串行但高效处理

async fn run(mut client: Client, mut rx: Receiver<Message>) {
    // Repeatedly pop messages from the channel. A return value of `None`
    // indicates that all `BufferedClient` handles have dropped and there will never be
    // another message sent on the channel.

    // 【知识点：channel 的关闭机制】
    // 当所有Sender（tx）都被丢弃时，recv() 会返回 None
    // 这提供了优雅的关闭机制：当所有BufferedClient句柄被丢弃后，
    // 后台任务会自动退出循环并结束。
    while let Some((cmd, tx)) = rx.recv().await {
        // The command is forwarded to the connection

        // 【知识点：命令分发与执行】
        // 根据命令类型调用对应的Client方法
        // 注意：这里的 .await 是必须的，因为Client方法是异步的
        let response = match cmd {
            Command::Get(key) => client.get(&key).await,
            // Set命令成功后返回None，与其他命令保持一致
            Command::Set(key, value) => client.set(&key, value).await.map(|_| None),
        };

        // Send the response back to the caller.
        //
        // Failing to send the message indicates the `rx` half dropped
        // before receiving the message. This is a normal runtime event.

        // 【知识点：忽略发送错误】
        // 使用 let _ = 忽略发送失败的情况。
        // 发送失败意味着调用者已经丢弃了接收端（如调用者被取消或panic），
        // 这是正常的运行时事件，不需要特殊处理。
        let _ = tx.send(response);
    }
}

// 【知识点：#[derive(Clone)]】
// 自动实现Clone trait，使BufferedClient可以被克隆并传递给多个任务。
// 这是实现共享访问的关键：多个任务各自持有Sender的克隆，
// 所有Sender都指向同一个Receiver。
#[derive(Clone)]
pub struct BufferedClient {
    tx: Sender<Message>,
}

impl BufferedClient {
    /// Create a new client request buffer
    ///
    /// The `Client` performs Redis commands directly on the TCP connection. Only a
    /// single request may be in-flight at a given time and operations require
    /// mutable access to the `Client` handle. This prevents using a single Redis
    /// connection from multiple Tokio tasks.
    ///
    /// The strategy for dealing with this class of problem is to spawn a dedicated
    /// Tokio task to manage the Redis connection and using "message passing" to
    /// operate on the connection. Commands are pushed into a channel. The
    /// connection task pops commands off of the channel and applies them to the
    /// Redis connection. When the response is received, it is forwarded to the
    /// original requester.
    ///
    /// The returned `BufferedClient` handle may be cloned before passing the new handle to
    /// separate tasks.
    pub fn buffer(client: Client) -> BufferedClient {
        // Setting the message limit to a hard coded value of 32. in a real-app, the
        // buffer size should be configurable, but we don't need to do that here.

        // 【知识点：有界通道 (Bounded Channel)】
        // channel(32) 创建一个容量为32的有界通道。
        //
        // 有界vs无界：
        // - 有界通道：当缓冲区满时，send().await会等待（反压机制）
        // - 无界通道：可以无限累积消息，可能导致内存耗尽
        //
        // 在生产环境中，缓冲区大小应该根据负载特性配置：
        // - 太小：生产者频繁阻塞
        // - 太大：延迟增加，内存占用高
        let (tx, rx) = channel(32);

        // Spawn a task to process requests for the connection.

        // 【知识点：后台任务的设计】
        // tokio::spawn 创建一个新的异步任务来执行run函数。
        // 这个任务：
        // 1. 在后台持续运行
        // 2. 独占Client的所有权（解决&mut self问题）
        // 3. 顺序处理队列中的命令
        //
        // 【知识点：move 关键字】
        // async move { ... } 将client和rx的所有权转移给闭包。
        // 这是必须的，因为新任务可能在不同的线程上执行，
        // 需要确保数据的生命周期足够长。
        tokio::spawn(async move { run(client, rx).await });

        // Return the `BufferedClient` handle.
        BufferedClient { tx }
    }

    /// Get the value of a key.
    ///
    /// Same as `Client::get` but requests are **buffered** until the associated
    /// connection has the ability to send the request.
    pub async fn get(&mut self, key: &str) -> Result<Option<Bytes>> {
        // Initialize a new `Get` command to send via the channel.
        let get = Command::Get(key.into());

        // Initialize a new oneshot to be used to receive the response back from the connection.
        // 【知识点：每个请求独立的响应通道】
        // 每次调用都创建一个新的oneshot通道。
        // 这是必要的，因为：
        // 1. 多个并发请求需要独立的响应通道
        // 2. oneshot确保每个响应只被一个接收者获取
        let (tx, rx) = oneshot::channel();

        // Send the request
        // 【知识点：await 在负载高时的行为】
        // 如果通道缓冲区已满（有32个未处理请求），
        // send().await 会挂起直到有空间。
        // 这是一种反压（backpressure）机制，防止系统过载。
        self.tx.send((get, tx)).await?;

        // Await the response
        // 【知识点：错误处理】
        // rx.await 可能失败（发送端被丢弃），需要处理错误。
        // 使用 match 分别处理成功和失败情况。
        match rx.await {
            Ok(res) => res,
            Err(err) => Err(err.into()),
        }
    }

    /// Set `key` to hold the given `value`.
    ///
    /// Same as `Client::set` but requests are **buffered** until the associated
    /// connection has the ability to send the request
    pub async fn set(&mut self, key: &str, value: Bytes) -> Result<()> {
        // Initialize a new `Set` command to send via the channel.
        let set = Command::Set(key.into(), value);

        // Initialize a new oneshot to be used to receive the response back from the connection.
        let (tx, rx) = oneshot::channel();

        // Send the request
        self.tx.send((set, tx)).await?;

        // Await the response
        // 【知识点：map 转换结果类型】
        // Set命令的原始返回类型是 ()，但统一接口返回 Option<Bytes>
        // 这里使用 map(|_| ()) 将 Some(Bytes) 转换为 ()
        match rx.await {
            Ok(res) => res.map(|_| ()),
            Err(err) => Err(err.into()),
        }
    }
}
