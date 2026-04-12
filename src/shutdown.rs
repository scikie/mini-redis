use tokio::sync::broadcast;

// ============================================================================
// 【知识点：优雅关闭（Graceful Shutdown）】
// 中文解释：优雅关闭是指在服务器关闭时，需要让正在处理的请求完成响应，
// 资源得到正确释放，连接被妥善关闭，而不是突然终止。
// 
// 为什么需要专门处理关闭信号：
// 1. 避免数据丢失：正在处理的请求可能涉及数据写入，突然关闭会导致数据丢失
// 2. 资源释放：需要关闭文件句柄、数据库连接、网络连接等资源
// 3. 用户体验：让客户端收到完整的响应，而不是连接突然断开
// 4. 一致性：确保系统状态保持一致，避免部分完成的操作
// 
// 在mini-redis中，当收到关闭信号时，服务器会：
// - 停止接受新的连接
// - 等待现有连接处理完成
// - 清理资源后退出
// ============================================================================

/// Listens for the server shutdown signal.
///
/// Shutdown is signalled using a `broadcast::Receiver`. Only a single value is
/// ever sent. Once a value has been sent via the broadcast channel, the server
/// should shutdown.
///
/// The `Shutdown` struct listens for the signal and tracks that the signal has
/// been received. Callers may query for whether the shutdown signal has been
/// received or not.
#[derive(Debug)]
pub(crate) struct Shutdown {
    /// `true` if the shutdown signal has been received
    ///
    /// 【知识点：状态标志】
    /// 中文解释：is_shutdown 是一个内部状态标志，用于记录是否已经收到关闭信号。
    /// 为什么要这个标志：
    /// 1. 避免重复等待：如果已经收到过信号，后续调用可以直接返回，不需要再次等待
    /// 2. 同步场景使用：在非异步代码中，可以通过 is_shutdown() 方法快速查询状态
    /// 3. 幂等性保证：确保无论调用多少次 recv()，结果都是一致的
    is_shutdown: bool,

    /// The receive half of the channel used to listen for shutdown.
    ///
    /// 【知识点：Broadcast通道】
    /// 中文解释：broadcast::Receiver 是 Tokio 提供的广播通道的接收端。
    /// 
    /// 特点：
    /// - 一对多通信：一个发送者可以通知多个接收者
    /// - 所有接收者都能收到相同的消息（克隆消息）
    /// - 适合关闭信号场景：需要同时通知所有正在运行的任务
    /// 
    /// 为什么使用 broadcast 而不是 mpsc 或 oneshot：
    /// - mpsc（多生产者单消费者）：只能有一个接收者，无法通知多个任务
    /// - oneshot（一次性）：虽然可以克隆Sender，但需要管理多个Sender
    /// - broadcast（广播）：天然支持一个信号通知多个接收者，每个任务一个Receiver
    notify: broadcast::Receiver<()>,
}

impl Shutdown {
    /// Create a new `Shutdown` backed by the given `broadcast::Receiver`.
    ///
    /// 【知识点：构造函数与可见性】
    /// 中文解释：
    /// pub(crate) 是 Rust 的可见性修饰符，表示该函数在当前 crate 内是公开的，
    /// 但对 crate 外部是私有的。这是 Rust 模块系统的一部分：
    /// - pub：完全公开，任何地方可见
    /// - pub(crate)：只在当前 crate 内可见
    /// - pub(super)：只在父模块可见
    /// - 默认（无修饰符）：只在当前模块可见
    ///
    /// 参数 notify 是一个 broadcast::Receiver<()>：
    /// - () 表示空元组，作为信号载体（只需要通知，不需要携带数据）
    /// - 类似于 "ping" 信号，收到即表示需要关闭
    pub(crate) fn new(notify: broadcast::Receiver<()>) -> Shutdown {
        Shutdown {
            // 初始状态为 false，表示尚未收到关闭信号
            is_shutdown: false,
            notify,
        }
    }

    /// Returns `true` if the shutdown signal has been received.
    ///
    /// 【知识点：状态查询方法】
    /// 中文解释：
    /// 这是一个简单的 getter 方法，用于查询当前是否已经收到关闭信号。
    /// 
    /// 使用场景：
    /// 1. 在同步代码中快速检查状态
    /// 2. 在轮询循环中判断是否继续执行
    /// 3. 避免不必要的异步等待
    ///
    /// &self 表示借用实例的不可变引用，不获取所有权
    pub(crate) fn is_shutdown(&self) -> bool {
        self.is_shutdown
    }

    /// Receive the shutdown notice, waiting if necessary.
    ///
    /// 【知识点：异步等待与取消安全】
    /// 中文解释：
    /// async fn 表示这是一个异步函数，调用者需要使用 .await 来执行。
    /// 
    /// 异步等待的原理：
    /// - 当调用 recv().await 时，如果信号还未到达，当前任务会挂起（让出CPU）
    /// - 一旦信号到达，任务被唤醒，继续执行
    /// - 这不会阻塞整个线程，其他任务可以继续运行
    ///
    /// 为什么先检查 is_shutdown：
    /// - 避免重复等待：如果已经收到过信号，直接返回
    /// - 幂等性：多次调用 recv() 结果一致
    /// - 性能优化：避免不必要的异步操作
    ///
    /// &mut self 的原因：
    /// broadcast::Receiver::recv() 需要可变引用，因为它会修改内部状态
    ///（例如更新接收位置、清理缓冲区等）
    pub(crate) async fn recv(&mut self) {
        // If the shutdown signal has already been received, then return
        // immediately.
        //
        // 【知识点：提前返回模式】
        // 中文解释：这种写法称为 "guard clause"（守卫子句）或提前返回。
        // 相比嵌套 if-else，提前返回让代码更扁平、更易读。
        if self.is_shutdown {
            return;
        }

        // Cannot receive a "lag error" as only one value is ever sent.
        //
        // 【知识点：Broadcast通道的 Lag Error】
        // 中文解释：
        // Lag Error（滞后错误）是 broadcast 通道特有的错误类型。
        // 
        // 产生原因：
        // - broadcast 通道有容量限制（默认16个消息）
        // - 如果接收者处理速度慢，会落后于发送者
        // - 当接收者落后太多，缓冲的消息被覆盖时，会收到 Lag Error
        //
        // 为什么这里不会收到 Lag Error：
        // - 关闭信号只发送一次（only one value is ever sent）
        // - 只有一个消息，不存在"落后"的问题
        // - 所有接收者要么收到这个消息，要么在消息发送前等待
        //
        // let _ = ... 的用法：
        // - 表示我们有意忽略返回值
        // - 告诉编译器：我知道这里有返回值，但我不需要它
        // - 如果不写 let _，编译器会警告未使用的 Result
        let _ = self.notify.recv().await;

        // Remember that the signal has been received.
        //
        // 【知识点：状态持久化】
        // 中文解释：
        // 收到信号后设置标志的原因：
        // 1. 记录状态：后续调用 is_shutdown() 能返回 true
        // 2. 防止重复等待：下次调用 recv() 会直接返回
        // 3. 与通道解耦：即使通道被关闭，我们仍然知道已经收到过信号
        //
        // 这种设计使得 Shutdown 结构体可以安全地在多个地方使用，
        // 而不必担心重复等待或状态不一致的问题。
        self.is_shutdown = true;
    }
}
