//! 【知识点：模块级注释 - Redis服务器核心实现】
//! Minimal Redis server implementation
//!
//! 这是mini-redis服务器的核心实现模块，使用Tokio异步运行时构建。
//!
//! 【知识点：Tokio异步服务器架构】
//! Tokio是Rust的异步运行时，提供：
//! - 基于事件循环的任务调度（类似Node.js或Go的goroutine）
//! - 高性能的非阻塞I/O操作
//! - 轻量级的任务（task）机制，可以在单线程上并发执行数万任务
//!
//! 【知识点：服务器基本架构】
//! 本服务器的架构模式：
//! 1. 主循环（Listener）负责接受TCP连接
//! 2. 每个连接在一个独立的异步任务（Handler）中处理
//! 3. 使用信号量限制并发连接数
//! 4. 使用广播通道实现优雅关闭（graceful shutdown）
//!
//! Provides an async `run` function that listens for inbound connections,
//! spawning a task per connection.

use crate::{Command, Connection, Db, DbDropGuard, Shutdown};

// 【知识点：std::future::Future - Rust的异步核心】
// Future是Rust异步编程的核心trait，代表一个异步计算，可能在将来某个时间点完成。
// 类似于JavaScript的Promise或C#的Task。
// Future在Rust中是惰性的：只有被.await时才会实际执行。
use std::future::Future;

// 【知识点：std::sync::Arc - 原子引用计数】
// Arc = Atomically Reference Counted（原子引用计数）
// - 允许多个线程/任务共享同一个数据的所有权
// - 通过引用计数管理生命周期，当最后一个Arc被drop时，数据被释放
// - "原子"意味着线程安全，可以在多线程环境中使用
// 对比Rc：Rc是普通引用计数，不是线程安全的；Arc是线程安全的版本
use std::sync::Arc;

// 【知识点：Tokio网络模块】
// TcpListener: 用于监听TCP端口，接受入站连接（类似socket编程中的bind+listen）
// TcpStream: 代表一个TCP连接的双向字节流（类似socket的accept返回的fd）
use tokio::net::{TcpListener, TcpStream};

// 【知识点：Tokio同步原语】
// broadcast: 广播通道，一对多通信。一个发送者，多个接收者，每个接收者都能收到所有消息
//            用于优雅关闭：服务器发送关闭信号，所有连接都能收到
// mpsc: 多生产者单消费者通道（Multiple Producer Single Consumer）
//       多个发送者，一个接收者。用于等待所有连接完成关闭
// Semaphore: 信号量，用于控制并发访问的数量。这里是限制最大连接数
use tokio::sync::{broadcast, mpsc, Semaphore};

// 【知识点：Tokio时间模块】
// time: 提供异步睡眠（sleep）、超时（timeout）等功能
// Duration: 时间间隔类型，来自标准库，表示一段时间
use tokio::time::{self, Duration};

// 【知识点：Tracing日志框架】
// tracing是Rust的异步感知日志/分布式追踪框架
// - debug!, error!, info!: 不同级别的日志宏
// - instrument: 用于自动为函数/方法创建span，追踪执行流程
// 相比log crate，tracing能更好地处理异步代码的执行上下文
use tracing::{debug, error, info, instrument};

/// 【知识点：Listener结构体 - 服务器监听器状态】
/// Server listener state. Created in the `run` call. It includes a `run` method
/// which performs the TCP listening and initialization of per-connection state.
///
/// Listener是服务器的核心组件，负责：
/// 1. 监听TCP端口并接受新连接
/// 2. 管理共享数据库状态
/// 3. 控制并发连接数
/// 4. 协调优雅关闭过程
#[derive(Debug)]
struct Listener {
    /// 【知识点：db_holder - 数据库句柄与DbDropGuard模式】
    /// Shared database handle.
    ///
    /// Contains the key / value store as well as the broadcast channels for
    /// pub/sub.
    ///
    /// This holds a wrapper around an `Arc`. The internal `Db` can be
    /// retrieved and passed into the per connection state (`Handler`).
    ///
    /// 【DbDropGuard模式详解】
    /// DbDropGuard是一个RAII（资源获取即初始化）包装器：
    /// - 它持有数据库的共享所有权（通过Arc）
    /// - 当DbDropGuard被drop时，它会触发数据库的清理逻辑
    /// - 这样可以确保即使程序panic，数据库资源也能被正确释放
    /// - 这是Rust中处理资源生命周期的一种惯用模式
    db_holder: DbDropGuard,

    /// 【知识点：TCP监听器】
    /// TCP listener supplied by the `run` caller.
    ///
    /// TcpListener负责监听指定的地址和端口，当有新客户端连接时，
    /// accept()方法返回一个TcpStream用于与客户端通信。
    listener: TcpListener,

    /// 【知识点：Semaphore信号量 - 连接数限制】
    /// Limit the max number of connections.
    ///
    /// A `Semaphore` is used to limit the max number of connections. Before
    /// attempting to accept a new connection, a permit is acquired from the
    /// semaphore. If none are available, the listener waits for one.
    ///
    /// When handlers complete processing a connection, the permit is returned
    /// to the semaphore.
    ///
    /// 【Semaphore工作原理】
    /// - Semaphore维护一个计数器，初始值为MAX_CONNECTIONS（250）
    /// - 每次accept新连接前，需要acquire一个permit（许可）
    /// - 如果计数器为0，acquire会异步等待，直到有连接释放permit
    /// - 当连接处理完成，permit被drop，计数器+1
    /// - 使用Arc包装是因为Semaphore需要在多个异步任务间共享
    limit_connections: Arc<Semaphore>,

    /// 【知识点：broadcast通道 - 优雅关闭机制】
    /// Broadcasts a shutdown signal to all active connections.
    ///
    /// The initial `shutdown` trigger is provided by the `run` caller. The
    /// server is responsible for gracefully shutting down active connections.
    /// When a connection task is spawned, it is passed a broadcast receiver
    /// handle. When a graceful shutdown is initiated, a `()` value is sent via
    /// the broadcast::Sender. Each active connection receives it, reaches a
    /// safe terminal state, and completes the task.
    ///
    /// 【broadcast通道详解】
    /// - broadcast是一种一对多的通信方式
    /// - 每个Handler在创建时会调用subscribe()获取一个接收者
    /// - 当服务器收到关闭信号时，通过Sender发送一个消息
    /// - 所有订阅者（Handler）都能收到这个消息，开始优雅关闭
    /// - 类型Sender<()>表示发送空元组，只用于通知，不携带数据
    notify_shutdown: broadcast::Sender<()>,

    /// 【知识点：mpsc通道 - 等待连接完成】
    /// Used as part of the graceful shutdown process to wait for client
    /// connections to complete processing.
    ///
    /// Tokio channels are closed once all `Sender` handles go out of scope.
    /// When a channel is closed, the receiver receives `None`. This is
    /// leveraged to detect all connection handlers completing. When a
    /// connection handler is initialized, it is assigned a clone of
    /// `shutdown_complete_tx`. When the listener shuts down, it drops the
    /// sender held by this `shutdown_complete_tx` field. Once all handler tasks
    /// complete, all clones of the `Sender` are also dropped. This results in
    /// `shutdown_complete_rx.recv()` completing with `None`. At this point, it
    /// is safe to exit the server process.
    ///
    /// 【优雅关闭的实现原理】
    /// 1. 服务器启动时创建一个mpsc通道：(tx, rx)
    /// 2. 每个Handler克隆一个Sender，但通常不直接使用（用_前缀命名）
    /// 3. 当关闭信号触发时，主线程drop它持有的Sender
    /// 4. 但Handler们还持有Sender的克隆，所以通道不会立即关闭
    /// 5. 当所有Handler完成并drop后，所有的Sender克隆都被释放
    /// 6. 此时mpsc通道关闭，rx.recv()返回None，服务器可以安全退出
    shutdown_complete_tx: mpsc::Sender<()>,
}

/// 【知识点：Handler结构体 - 单连接处理器】
/// Per-connection handler. Reads requests from `connection` and applies the
/// commands to `db`.
///
/// 每个Handler负责处理一个客户端连接的生命周期：
/// - 读取客户端发送的命令帧
/// - 解析并执行命令
/// - 将结果写回客户端
/// - 响应关闭信号，实现优雅关闭
///
/// Handler在一个独立的Tokio任务中运行，实现了并发处理多个连接。
#[derive(Debug)]
struct Handler {
    /// 【知识点：共享数据库状态】
    /// Shared database handle.
    ///
    /// When a command is received from `connection`, it is applied with `db`.
    /// The implementation of the command is in the `cmd` module. Each command
    /// will need to interact with `db` in order to complete the work.
    ///
    /// 【Arc的工作原理】
    /// - Db内部是Arc<DbInner>，因此克隆Db只是增加引用计数，成本低
    /// - 多个Handler共享同一个数据库状态
    /// - 使用Arc确保线程安全：多个任务可以同时读取/写入数据库
    db: Db,

    /// 【知识点：Connection - Redis协议帧处理】
    /// The TCP connection decorated with the redis protocol encoder / decoder
    /// implemented using a buffered `TcpStream`.
    ///
    /// When `Listener` receives an inbound connection, the `TcpStream` is
    /// passed to `Connection::new`, which initializes the associated buffers.
    /// `Connection` allows the handler to operate at the "frame" level and keep
    /// the byte level protocol parsing details encapsulated in `Connection`.
    ///
    /// 【Connection的职责】
    /// - 包装TcpStream，提供缓冲区
    /// - 实现RESP（Redis Serialization Protocol）协议解析
    /// - 将字节流转换为Frame（命令帧），方便上层处理
    /// - 将响应帧序列化为字节流发送给客户端
    connection: Connection,

    /// 【知识点：Shutdown - 关闭通知包装器】
    /// Listen for shutdown notifications.
    ///
    /// A wrapper around the `broadcast::Receiver` paired with the sender in
    /// `Listener`. The connection handler processes requests from the
    /// connection until the peer disconnects **or** a shutdown notification is
    /// received from `shutdown`. In the latter case, any in-flight work being
    /// processed for the peer is continued until it reaches a safe state, at
    /// which point the connection is terminated.
    ///
    /// 【设计考量】
    /// - 为什么不直接用broadcast::Receiver？因为Shutdown提供了更清晰的API
    /// - Shutdown封装了接收逻辑，使代码更具可读性和可维护性
    /// - is_shutdown()方法可以检查是否收到关闭信号
    /// - recv()方法可以等待关闭信号
    shutdown: Shutdown,

    /// 【知识点：生命周期管理与mpsc】
    /// Not used directly. Instead, when `Handler` is dropped...?
    ///
    /// 【_shutdown_complete的设计意图】
    /// - 这个Sender本身从不直接发送消息
    /// - 它的存在是为了利用Rust的drop语义
    /// - 当Handler被drop时，这个Sender也会被drop
    /// - 主线程通过监测所有Sender是否都被drop来判断所有连接是否已完成
    /// - 前缀_表示"有意不使用"，避免编译器警告
    _shutdown_complete: mpsc::Sender<()>,
}

/// 【知识点：MAX_CONNECTIONS - 最大连接数限制】
/// Maximum number of concurrent connections the redis server will accept.
///
/// When this limit is reached, the server will stop accepting connections until
/// an active connection terminates.
///
/// 【为什么需要限制连接数】
/// 1. **资源保护**：每个连接都需要内存（缓冲区、状态等）
///    - TCP缓冲区（通常几KB到几十KB）
///    - Handler结构体的内存
///    - 连接相关的系统资源（文件描述符等）
///
/// 2. **防止拒绝服务攻击（DoS）**：
///    - 恶意客户端可以创建大量连接耗尽服务器资源
///    - 限制连接数是一种基本的防护措施
///
/// 3. **保证服务质量**：
///    - 过多的并发会降低每个连接的处理质量
///    - 合理的限制可以确保现有连接的性能
///
/// 4. **系统限制**：
///    - 操作系统对每个进程的文件描述符数量有限制
///    - 超过限制会导致accept失败
///
/// 【生产环境的考虑】
/// A real application will want to make this value configurable, but for this
/// example, it is hard coded.
///
/// 【为什么是250】
/// This is also set to a pretty low value to discourage using this in
/// production (you'd think that all the disclaimers would make it obvious that
/// this is not a serious project... but I thought that about mini-http as
/// well).
const MAX_CONNECTIONS: usize = 250;

/// 【知识点：run函数 - 服务器入口点】
/// Run the mini-redis server.
///
/// Accepts connections from the supplied listener. For each inbound connection,
/// a task is spawned to handle that connection. The server runs until the
/// `shutdown` future completes, at which point the server shuts down
/// gracefully.
///
/// `tokio::signal::ctrl_c()` can be used as the `shutdown` argument. This will
/// listen for a SIGINT signal.
///
/// 【函数参数说明】
/// - listener: 已绑定到端口的TcpListener，由调用者创建
/// - shutdown: 一个Future，当它完成时触发服务器关闭
///   使用impl Future实现了泛型，可以接受任何Future类型
pub async fn run(listener: TcpListener, shutdown: impl Future) {
    // 【知识点：广播通道创建】
    // When the provided `shutdown` future completes, we must send a shutdown
    // message to all active connections. We use a broadcast channel for this
    // purpose. The call below ignores the receiver of the broadcast pair, and when
    // a receiver is needed, the subscribe() method on the sender is used to create
    // one.
    //
    // broadcast::channel(1)创建一个容量为1的广播通道
    // - 容量为1意味着如果接收者来不及接收，新消息会覆盖旧消息
    // - 对于关闭信号，我们只需要最新的状态，所以容量1足够
    // - 忽略接收者(_)是因为Listener只负责发送，Handler们会订阅
    let (notify_shutdown, _) = broadcast::channel(1);

    // 【知识点：mpsc通道创建】
    // mpsc::channel(1)创建一个容量为1的多生产者单消费者通道
    // - shutdown_complete_tx: 发送者，会被克隆给每个Handler
    // - shutdown_complete_rx: 接收者，用于等待所有连接完成
    let (shutdown_complete_tx, mut shutdown_complete_rx) = mpsc::channel(1);

    // 【知识点：初始化Listener状态】
    // Initialize the listener state
    let mut server = Listener {
        listener,
        db_holder: DbDropGuard::new(),
        limit_connections: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
        notify_shutdown,
        shutdown_complete_tx,
    };

    // 【知识点：tokio::select!宏 - 并发等待多个异步操作】
    // Concurrently run the server and listen for the `shutdown` signal. The
    // server task runs until an error is encountered, so under normal
    // circumstances, this `select!` statement runs until the `shutdown` signal
    // is received.
    //
    // `select!`语句的格式：
    // ```
    // <模式绑定> = <异步操作> => <处理代码>
    // ```
    //
    // 【select!的核心机制】
    // - 所有分支的异步操作并发执行
    // - 当**任意一个**操作完成时，其他操作被取消（drop）
    // - 执行对应分支的处理代码
    //
    // 【类比理解】
    // 类似JavaScript的Promise.race()，或者Go的select语句
    // 这是异步Rust的核心控制流原语
    //
    // 更多信息：https://docs.rs/tokio/*/tokio/macro.select.html
    tokio::select! {
        res = server.run() => {
            // 如果这里收到错误，说明TCP接受连接多次失败，服务器放弃并关闭
            // 单个连接的错误不会传播到这里
            if let Err(err) = res {
                error!(cause = %err, "failed to accept");
            }
        }
        _ = shutdown => {
            // 收到关闭信号（如Ctrl+C）
            info!("shutting down");
        }
    }

    // 【知识点：优雅关闭流程 - 第1步：触发关闭信号】
    // Extract the `shutdown_complete` receiver and transmitter
    // explicitly drop `shutdown_transmitter`. This is important, as the
    // `.await` below would otherwise never complete.
    let Listener {
        shutdown_complete_tx,
        notify_shutdown,
        ..
    } = server;

    // 当notify_shutdown被drop时，所有订阅者会收到关闭通知
    // 这触发所有Handler开始优雅关闭
    drop(notify_shutdown);

    // 【知识点：优雅关闭流程 - 第2步：等待所有连接完成】
    // Drop final `Sender` so the `Receiver` below can complete
    drop(shutdown_complete_tx);

    // Wait for all active connections to finish processing.
    // 当所有Handler的_sender都被drop后，mpsc通道关闭
    // recv()返回None，表示所有连接都已处理完毕
    // 这是优雅关闭的最后一步：确保没有正在处理的请求被中断
    let _ = shutdown_complete_rx.recv().await;
}

impl Listener {
    /// 【知识点：Listener::run - 主服务器循环】
    /// Run the server
    ///
    /// Listen for inbound connections. For each inbound connection, spawn a
    /// task to process that connection.
    ///
    /// # Errors
    ///
    /// Returns `Err` if accepting returns an error. This can happen for a
    /// number reasons that resolve over time. For example, if the underlying
    /// operating system has reached an internal limit for max number of
    /// sockets, accept will fail.
    ///
    /// The process is not able to detect when a transient error resolves
    /// itself. One strategy for handling this is to implement a back off
    /// strategy, which is what we do here.
    async fn run(&mut self) -> crate::Result<()> {
        info!("accepting inbound connections");

        // 【知识点：无限循环接受连接】
        // loop {}创建一个无限循环，服务器持续运行直到发生错误或被关闭
        loop {
            // 【知识点：Semaphore::acquire_owned - 获取许可】
            // Wait for a permit to become available
            //
            // `acquire_owned`返回一个与信号量绑定的许可（OwnedSemaphorePermit）
            // 当permit被drop时，它会自动返回给信号量，计数器+1
            //
            // 【为什么用acquire_owned而不是acquire】
            // - acquire_owned返回的permit可以跨任务/线程移动（'static生命周期）
            // - 我们需要将permit移动到新spawn的任务中
            // - acquire返回的permit借用信号量，不能跨任务移动
            //
            // 【clone Arc的原因】
            // Semaphore被Arc包装，clone Arc增加引用计数，而不是克隆整个信号量
            let permit = self
                .limit_connections
                .clone()
                .acquire_owned()
                .await
                .unwrap();

            // 【知识点：指数退避的错误处理】
            // Accept a new socket. This will attempt to perform error handling.
            // The `accept` method internally attempts to recover errors, so an
            // error here is non-recoverable.
            let socket = self.accept().await?;

            // 【知识点：创建Handler】
            // Create the necessary per-connection handler state.
            let mut handler = Handler {
                // 获取数据库句柄（内部是Arc::clone）
                db: self.db_holder.db(),

                // 用TcpStream初始化Connection，分配读写缓冲区
                connection: Connection::new(socket),

                // 【知识点：订阅关闭信号】
                // subscribe()创建一个新的接收者，监听关闭广播
                // Shutdown是broadcast::Receiver的包装器
                shutdown: Shutdown::new(self.notify_shutdown.subscribe()),

                // 【知识点：克隆mpsc Sender】
                // 克隆Sender给Handler，当Handler被drop时Sender也被drop
                // 这是优雅关闭机制的关键：通过Sender的生命周期追踪Handler的生命周期
                _shutdown_complete: self.shutdown_complete_tx.clone(),
            };

            // 【知识点：tokio::spawn - 创建异步任务】
            // Spawn a new task to process the connections.
            //
            // 【Tokio任务的特性】
            // - 类似绿色线程，轻量级（初始只有几百字节栈）
            // - 由Tokio运行时调度，可以并发执行数万个任务
            // - 任务是非阻塞的，.await点可以切换执行其他任务
            //
            // 【async move闭包】
            // - async创建异步块
            // - move转移handler和permit的所有权到新任务
            // - 这样闭包拥有它需要的所有数据，可以独立执行
            tokio::spawn(async move {
                // 处理连接。如果遇到错误，记录日志但不影响其他连接
                if let Err(err) = handler.run().await {
                    error!(cause = ?err, "connection error");
                }
                // 【知识点：permit的自动释放】
                // 显式drop permit，将它返回给信号量
                // 这样Semaphore的计数器+1，可以accept新连接
                // 注意：即使没有显式drop，permit在作用域结束时也会被drop
                drop(permit);
            });
        }
    }

    /// 【知识点：accept方法 - 指数退避策略】
    /// Accept an inbound connection.
    ///
    /// Errors are handled by backing off and retrying. An exponential backoff
    /// strategy is used. After the first failure, the task waits for 1 second.
    /// After the second failure, the task waits for 2 seconds. Each subsequent
    /// failure doubles the wait time. If accepting fails on the 6th try after
    /// waiting for 64 seconds, then this function returns with an error.
    ///
    /// 【知识点：什么是指数退避（Exponential Backoff）】
    /// 指数退避是一种错误重试策略：
    /// - 第1次失败：等待1秒
    /// - 第2次失败：等待2秒
    /// - 第3次失败：等待4秒
    /// - 第4次失败：等待8秒
    /// - 第5次失败：等待16秒
    /// - 第6次失败：等待32秒
    /// - 第7次失败：等待64秒，然后放弃
    ///
    /// 【为什么需要指数退避】
    /// 1. **临时性错误**：许多错误是暂时的（如系统资源暂时不足）
    /// 2. **避免忙等待**：如果立即重试，可能再次失败，浪费CPU
    /// 3. **给系统恢复时间**：等待时间越长，系统恢复的可能性越大
    /// 4. **防止雪崩**：立即重试可能加重系统负担
    ///
    /// 【应用场景】
    /// - 网络请求重试
    /// - 数据库连接重试
    /// - TCP accept错误处理
    async fn accept(&mut self) -> crate::Result<TcpStream> {
        // 初始退避时间为1秒
        let mut backoff = 1;

        // Try to accept a few times
        loop {
            // 尝试接受连接
            match self.listener.accept().await {
                // 成功：返回TcpStream（忽略地址信息_）
                Ok((socket, _)) => return Ok(socket),
                Err(err) => {
                    // 【知识点：退避上限检查】
                    // 如果退避时间超过64秒，放弃重试
                    // 这意味着最多重试6次（1, 2, 4, 8, 16, 32）
                    if backoff > 64 {
                        // Accept has failed too many times. Return the error.
                        return Err(err.into());
                    }
                }
            }

            // 【知识点：异步睡眠】
            // time::sleep是异步的，不会阻塞线程
            // 在睡眠期间，Tokio可以调度其他任务执行
            // Duration::from_secs将秒数转换为Duration类型
            time::sleep(Duration::from_secs(backoff)).await;

            // 【知识点：指数增长】
            // 将退避时间翻倍，实现指数增长
            backoff *= 2;
        }
    }
}

impl Handler {
    /// 【知识点：Handler::run - 处理单个连接】
    /// Process a single connection.
    ///
    /// Request frames are read from the socket and processed. Responses are
    /// written back to the socket.
    ///
    /// Currently, pipelining is not implemented. Pipelining is the ability to
    /// process more than one request concurrently per connection without
    /// interleaving frames. See for more details:
    /// https://redis.io/topics/pipelining
    ///
    /// When the shutdown signal is received, the connection is processed until
    /// it reaches a safe state, at which point it is terminated.
    ///
    /// 【知识点：#[instrument]属性宏 - Tracing的自动追踪】
    /// #[instrument(skip(self))]是tracing crate提供的宏：
    /// - 自动为这个函数创建一个span（追踪范围）
    /// - 函数参数会自动作为span的字段记录
    /// - skip(self)表示不记录self字段（避免大量输出）
    /// - 这样可以看到函数何时开始、何时结束，以及执行时间
    ///
    /// 【Tracing Span的概念】
    /// Span代表一个时间段内的操作，类似于日志中的"进入函数"和"退出函数"，
    /// 但更适合异步代码，因为异步函数的执行可能是分段的。
    #[instrument(skip(self))]
    async fn run(&mut self) -> crate::Result<()> {
        // 【知识点：主处理循环】
        // As long as the shutdown signal has not been received, try to read a
        // new request frame.
        //
        // 循环条件检查：只要没有收到关闭信号，就继续处理请求
        // is_shutdown()检查广播通道是否收到关闭消息
        while !self.shutdown.is_shutdown() {
            // 【知识点：select!同时等待多个操作】
            // While reading a request frame, also listen for the shutdown
            // signal.
            //
            // 这里同时等待两个操作：
            // 1. 从连接读取帧（read_frame）
            // 2. 接收关闭信号（shutdown.recv()）
            // 哪个先完成就执行哪个分支
            let maybe_frame = tokio::select! {
                // 分支1：成功读取帧
                res = self.connection.read_frame() => res?,
                // 分支2：收到关闭信号
                _ = self.shutdown.recv() => {
                    // If a shutdown signal is received, return from `run`.
                    // This will result in the task terminating.
                    return Ok(());
                }
            };

            // 【知识点：处理客户端断开连接】
            // If `None` is returned from `read_frame()` then the peer closed
            // the socket. There is no further work to do and the task can be
            // terminated.
            //
            // read_frame返回None表示：
            // - 客户端正常关闭TCP连接（发送FIN包）
            // - 或者连接因错误而断开
            //
            // 函数返回Ok(())后，Handler持有的资源（Connection、
            // Shutdown订阅、SemaphorePermit等）通过RAII机制自动
            // drop清理，无需显式释放
            let frame = match maybe_frame {
                Some(frame) => frame,
                None => return Ok(()),
            };

            // 【知识点：帧解析为命令】
            // Convert the redis frame into a command struct.
            //
            // RESP协议帧被解析为Command枚举
            // from_frame可能返回错误（无效的命令格式或不支持的命令）
            let cmd = Command::from_frame(frame)?;

            // 【知识点：Tracing结构化日志】
            // debug!(?cmd)是tracing的语法糖，等价于：
            // debug!(cmd = ?cmd)
            // ?表示使用Debug trait格式化
            // 结构化日志便于后续的日志分析和搜索
            debug!(?cmd);

            // 【知识点：执行命令并发送响应】
            // Perform the work needed to apply the command.
            //
            // apply方法：
            // 1. 执行命令（可能修改数据库状态）
            // 2. 将响应写回connection
            // 3. 对于pub/sub命令，可能发送多个帧
            //
            // 传递&mut self.shutdown允许命令处理中检查关闭信号
            // （例如，pub/sub需要在关闭时取消订阅）
            cmd.apply(&self.db, &mut self.connection, &mut self.shutdown)
                .await?;
        }

        Ok(())
    }
}
