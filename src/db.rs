// 【模块概述】
// 本模块实现了 mini-redis 的核心内存数据库功能，包括：
// - 键值存储（Key-Value Store）：使用 HashMap 存储字符串键和 Bytes 值
// - 发布/订阅功能（Pub/Sub）：使用 broadcast 通道实现消息广播
// - 键过期机制（TTL）：使用 BTreeSet 维护过期时间，后台任务自动清理
//
// 【核心设计】
// 采用多线程共享状态模式：
// - DbDropGuard: RAII 包装器，确保资源优雅释放
// - Db: 数据库句柄，支持 Clone 共享
// - Shared: 实际共享状态，包含 Mutex 保护的数据
// - State: 具体数据结构（entries, pub_sub, expirations）
// - 后台任务: 异步清理过期键

use tokio::sync::{broadcast, Notify};
// 【知识点：tokio::sync::broadcast】
// broadcast 通道用于实现发布/订阅模式，特点：
// - 多生产者多消费者（MPMC）
// - 每个消息发送给所有当前订阅者
// - 通道有容量限制，满了会丢弃旧消息
// - send 返回接收者数量，可用于统计订阅者数

use tokio::time::{self, Duration, Instant};
// 【知识点：tokio::time】
// - Duration: 时间间隔，用于设置键的过期时间
// - Instant: 时间点，表示键的绝对过期时刻
// - time::sleep_until: 让后台任务休眠到下一个过期时间点

use bytes::Bytes;
// 【知识点：bytes::Bytes】
// - 引用计数的不可变字节序列
// - Clone 是 O(1) 的浅拷贝（增加引用计数），不会复制数据
// - 非常适合在网络应用中传递数据，避免不必要的内存复制

use std::collections::{BTreeSet, HashMap};
// 【知识点：集合选择】
// - HashMap: O(1) 平均时间复杂度的键值查找，用于存储 entries 和 pub_sub
// - BTreeSet: 有序集合，按键的自然顺序存储，用于 expirations
//   * 可以高效获取最小元素（最早过期的键）
//   * 内部是红黑树实现，查找、插入、删除都是 O(log n)

use std::sync::{Arc, Mutex};
// 【知识点：std::sync】
// - Arc: 原子引用计数，线程安全的共享所有权
//   * 当最后一个 Arc 被 drop 时，数据自动释放
//   * 适合在多个任务/线程间共享只读或可互斥访问的数据
// - Mutex: 互斥锁，保护共享数据的并发访问
//   * 注意：这里是 std::sync::Mutex，不是 tokio::sync::Mutex
//   * 选择依据见 Shared 结构体的详细注释

use tracing::debug;
// tracing 用于结构化日志记录，debug! 宏记录调试级别日志

/// 【知识点：RAII 模式】
/// RAII = Resource Acquisition Is Initialization（资源获取即初始化）
/// 
/// 【为什么需要 DbDropGuard】
/// Db 内部包含一个后台异步任务（用于清理过期键），这个任务持有 Shared 的 Arc 引用。
/// 如果只是简单地 Clone Db，当所有 Db 实例被 drop 后，后台任务可能仍在运行，
/// 因为它也持有一个 Arc。这会导致：
/// 1. 资源泄漏：后台任务无法收到停止信号，一直运行
/// 2. 无法优雅关闭：程序退出时后台任务可能还在忙
/// 
/// 【解决方案】
/// DbDropGuard 作为 Db 的拥有者，在析构时（Drop trait）显式调用 shutdown_purge_task()，
/// 通知后台任务停止。这样可以确保：
/// - 程序退出时后台任务能正确停止
/// - 所有资源被正确释放
/// 
/// 【使用方式】
/// 在 main 函数中创建 DbDropGuard，通过 db() 方法获取 Db 的 Clone 分发给各个连接。
/// 当 DbDropGuard 离开作用域（如程序退出）时，自动触发清理。
#[derive(Debug)]
pub(crate) struct DbDropGuard {
    /// 被包装的 Db 实例，DbDropGuard 被 drop 时会触发其清理
    db: Db,
}

/// 【知识点：数据库句柄与共享状态】
/// 
/// Db 是数据库的句柄（Handle），它本身不存储数据，而是持有指向共享状态的 Arc。
/// 这种设计的优势：
/// 
/// 1. **Clone 代价极低**：
///    实现 Clone trait，Clone 只增加 Arc 的引用计数，O(1) 时间复杂度
///    这使得每个连接都可以拥有自己的 Db 实例，方便并发处理
/// 
/// 2. **自动生命周期管理**：
///    当最后一个 Db 实例被 drop 时，Arc 的引用计数变为 0，Shared 自动释放
///    但后台任务需要额外处理（见 DbDropGuard）
/// 
/// 3. **线程安全**：
///    Arc<Shared> 可以安全地跨线程传递，Shared 内部的 Mutex 保证数据安全
/// 
/// 【后台任务】
/// 创建 Db 时会 spawn 一个异步任务 purge_expired_tasks，它：
/// - 循环检查是否有键过期
/// - 清理过期键
/// - 休眠到下一个过期时间点或被唤醒
/// - 响应 shutdown 信号优雅退出
#[derive(Debug, Clone)]
pub(crate) struct Db {
    /// 指向共享状态的 Arc，后台任务也持有 Arc<Shared> 的克隆
    shared: Arc<Shared>,
}

/// 【知识点：std::sync::Mutex vs tokio::sync::Mutex】
/// 
/// 【重要选择】这里使用 std::sync::Mutex 而非 tokio::sync::Mutex，原因：
/// 
/// 1. **临界区非常小**：
///    所有锁内操作都是纯内存操作（HashMap/BTreeSet 操作），没有 .await 点
///    因此不会阻塞异步运行时
/// 
/// 2. **性能考虑**：
///    std::sync::Mutex 比 tokio::sync::Mutex 更轻量
///    tokio::Mutex 设计用于锁需要跨越 .await 的场景
/// 
/// 3. **使用原则】
///    ┌─────────────────────────────────────────────────────────────┐
///    │  场景                          │  推荐选择                    │
///    ├─────────────────────────────────────────────────────────────┤
///    │  临界区有 .await               │  tokio::sync::Mutex          │
///    │  临界区无 .await 且很短        │  std::sync::Mutex            │
///    │  临界区很长或 CPU 密集型       │  用 spawn_blocking + std::Mutex│
///    └─────────────────────────────────────────────────────────────┘
/// 
/// 【知识点：tokio::sync::Notify】
/// Notify 是一个异步条件变量，用于：
/// - 后台任务等待：当没有过期键时，后台任务通过 notified().await 休眠
/// - 主动唤醒：当有新设置的键可能成为最早过期时，通过 notify_one() 唤醒后台任务
/// - 避免忙等待：相比轮询，这种方式更高效
#[derive(Debug)]
struct Shared {
    /// 【使用 std::sync::Mutex 的理由】
    /// - 无异步操作：锁内没有 .await 点
    /// - 临界区极短：只有几个集合操作
    /// - 性能更优：std Mutex 比 tokio Mutex 开销更小
    state: Mutex<State>,

    /// 【知识点：Notify 的作用】
    /// 通知后台任务处理过期键或停止：
    /// - 生产者（set 方法）：当新设置的键比当前最早的过期键还早时，调用 notify_one()
    /// - 消费者（后台任务）：调用 notified().await 等待通知，或超时继续
    /// 
    /// 这实现了高效的"事件驱动"模型，避免后台任务忙等待
    background_task: Notify,
}

/// 【知识点：State 数据结构】
/// State 包含数据库的核心数据，被 Mutex 保护：
/// 
/// 1. entries: HashMap<String, Entry>
///    - 存储键值对的主要数据结构
///    - O(1) 平均查找时间
///    - Entry 包含数据和过期时间
/// 
/// 2. pub_sub: HashMap<String, broadcast::Sender<Bytes>>
///    - Redis 有独立的发布/订阅命名空间（与键值空间分开）
///    - 每个频道对应一个 broadcast 发送端
///    - 订阅者通过 subscribe() 获取接收端
/// 
/// 3. expirations: BTreeSet<(Instant, String)>
///    - 【为什么用 BTreeSet 而不用 HashSet 或 Vec？】
///      ┌────────────────────────────────────────────────────────────┐
///      │  集合类型     │  查找最早过期  │  插入      │  删除        │
///      ├────────────────────────────────────────────────────────────┤
///      │  BTreeSet     │  O(1) 迭代器  │  O(log n)  │  O(log n)    │
///      │  HashSet      │  O(n) 全遍历  │  O(1)      │  O(1)        │
///      │  Vec          │  O(n)         │  O(1)      │  O(n)        │
///      │  BinaryHeap   │  O(1) peek    │  O(log n)  │  O(n)*       │
///      └────────────────────────────────────────────────────────────┘
///      * BinaryHeap 删除指定元素需要 O(n) 查找
///    
///    - BTreeSet 保持有序，iter().next() 直接获取最早过期的键（最小 Instant）
///    - 元组 (Instant, String) 的排序：先按 Instant，相同 Instant 再按 String
///      这处理了多个键在同一时刻过期的情况
/// 
/// 4. shutdown: bool
///    - 标记数据库是否正在关闭
///    - 由 shutdown_purge_task() 设置为 true
///    - 后台任务检测到后优雅退出
#[derive(Debug)]
struct State {
    /// 键值存储的主 HashMap，Key 是字符串，Value 是 Entry
    entries: HashMap<String, Entry>,

    /// 发布/订阅的频道映射，Key 是频道名，Value 是广播发送端
    pub_sub: HashMap<String, broadcast::Sender<Bytes>>,

    /// 【知识点：过期时间管理】
    /// BTreeSet 存储 (过期时间, 键名) 元组：
    /// - 按过期时间排序，便于快速找到下一个要过期的键
    /// - 需要键名来区分相同过期时间的不同键
    /// - 后台任务用 iter().next() 获取最早过期的键
    expirations: BTreeSet<(Instant, String)>,

    /// 关闭标志，为 true 时后台任务应该退出
    shutdown: bool,
}

/// 【知识点：Entry 结构】
/// 数据库中每个键值对对应一个 Entry，包含：
/// - data: Bytes 类型的值，引用计数共享，Clone 无拷贝
/// - expires_at: 可选的过期时间点，None 表示永不过期
#[derive(Debug)]
struct Entry {
    /// 存储的实际数据，Bytes 类型支持 O(1) Clone
    data: Bytes,

    /// 过期时间点，None 表示永不过期
    expires_at: Option<Instant>,
}

/// 【DbDropGuard 实现】
impl DbDropGuard {
    /// 【知识点：构造函数模式】
    /// 创建 DbDropGuard，内部初始化 Db 实例
    /// 这是 RAII 的起点：创建时初始化资源，析构时清理
    pub(crate) fn new() -> DbDropGuard {
        DbDropGuard { db: Db::new() }
    }

    /// 【知识点：Db 的 Clone 语义】
    /// 返回 Db 的 Clone，由于 Db 内部是 Arc，Clone 只增加引用计数
    /// 这使得多个连接可以共享同一个数据库实例
    pub(crate) fn db(&self) -> Db {
        self.db.clone()
    }
}

/// 【知识点：Drop Trait】
/// 实现 Drop trait 是 RAII 的核心，当 DbDropGuard 离开作用域时自动调用
/// 
/// 【为什么需要手动触发清理？】
/// 如果只依赖 Arc 的自动 drop，后台任务可能仍在运行：
/// - 后台任务持有 Shared 的 Arc，引用计数至少为 1
/// - 普通 Db 实例 drop 后，引用计数减 1，但后台任务仍持有引用
/// - 因此需要显式通知后台任务停止
/// 
/// 【流程】
/// 1. DbDropGuard drop
/// 2. 调用 shutdown_purge_task()
/// 3. 设置 shutdown = true
/// 4. 唤醒后台任务
/// 5. 后台任务检测到 shutdown，退出循环，drop 其 Arc
/// 6. 引用计数归零，Shared 被释放
impl Drop for DbDropGuard {
    fn drop(&mut self) {
        // 通知 Db 实例关闭清理过期键的后台任务
        self.db.shutdown_purge_task();
    }
}

/// 【Db 实现 - 核心数据库操作】
impl Db {
    /// 【知识点：初始化流程】
    /// 创建新的 Db 实例：
    /// 1. 初始化 State（空 HashMap、空 BTreeSet 等）
    /// 2. 用 Arc 包装 Shared
    /// 3. 【关键】spawn 后台任务 purge_expired_tasks
    ///    - 传入 Shared 的 Arc 克隆，使后台任务也能访问状态
    ///    - 任务立即开始执行，进入等待/清理循环
    /// 4. 返回 Db 句柄
    pub(crate) fn new() -> Db {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                entries: HashMap::new(),
                pub_sub: HashMap::new(),
                expirations: BTreeSet::new(),
                shutdown: false,
            }),
            background_task: Notify::new(),
        });

        // 【知识点：tokio::spawn】
        // 启动一个异步任务作为后台进程，它会并发运行：
        // - 参数是 Future，这里是 purge_expired_tasks 函数调用
        // - 返回 JoinHandle，但这里不需要存储它，因为通过 shutdown 标志控制生命周期
        // - 任务在后台独立运行，直到触发关闭
        tokio::spawn(purge_expired_tasks(shared.clone()));

        Db { shared }
    }

    /// 【知识点：读取操作】
    /// 根据键获取值：
    /// 1. 加锁获取 State 的访问权
    /// 2. 从 entries HashMap 中查找
    /// 3. 如果找到，clone() Bytes（O(1) 浅拷贝）
    /// 4. 如果键已过期但还未被清理，也会返回 None（但实际由后台任务保证清理）
    pub(crate) fn get(&self, key: &str) -> Option<Bytes> {
        // 获取锁，读取条目并克隆值
        // 使用 Bytes 存储数据，这里的 clone() 是浅拷贝，不复制实际数据
        let state = self.shared.state.lock().unwrap();
        state.entries.get(key).map(|entry| entry.data.clone())
    }

    /// 【知识点：写入操作与过期逻辑】
    /// 设置键值对，支持可选的过期时间
    /// 
    /// 【流程详解】
    /// 1. **加锁**：获取 State 的写锁
    /// 2. **计算过期时间**：
    ///    - 如果有 expire，计算 when = now + duration
    ///    - 【关键】判断是否需要通知后台任务：
    ///      * 使用 next_expiration() 获取当前最早的过期时间
    ///      * 如果新键的过期时间比当前最早的还早，或当前没有过期键，设置 notify = true
    /// 3. **插入条目**：更新 entries HashMap
    /// 4. **清理旧过期时间**：如果键之前有设置过期时间，从 expirations 中移除
    ///    - 【注意】必须先移除旧的，再插入新的，避免当新旧 (when, key) 相同时出错
    /// 5. **添加新过期时间**：如果有过期时间，插入 expirations BTreeSet
    /// 6. **释放锁**：在通知前 drop(state)，减少锁竞争
    /// 7. **条件通知**：如果 notify 为 true，调用 notify_one() 唤醒后台任务
    ///    - 后台任务被唤醒后会重新计算等待时间
    pub(crate) fn set(&self, key: String, value: Bytes, expire: Option<Duration>) {
        let mut state = self.shared.state.lock().unwrap();

        // 如果这个 set 操作设置的键会成为下一个过期的键，需要通知后台任务更新状态
        let mut notify = false;

        let expires_at = expire.map(|duration| {
            // 计算键的过期时间点
            let when = Instant::now() + duration;

            // 【知识点：条件通知逻辑】
            // 只有当新插入的过期时间是【最早】的，才需要通知后台任务
            // 因为后台任务只等待到下一个过期时间，新键比当前等待时间更早，
            // 如果不唤醒，新键会错过清理时机
            notify = state
                .next_expiration()
                .map(|expiration| expiration > when)
                .unwrap_or(true);

            when
        });

        // 插入条目到 HashMap
        let prev = state.entries.insert(
            key.clone(),
            Entry {
                data: value,
                expires_at,
            },
        );

        // 如果该键之前有关联的值且设置了过期时间，需要从 expirations 中移除旧的过期记录
        // 防止内存泄漏和错误的清理
        if let Some(prev) = prev {
            if let Some(when) = prev.expires_at {
                // 清理旧过期时间
                state.expirations.remove(&(when, key.clone()));
            }
        }

        // 【知识点：先移除后插入】
        // 如果先插入再移除，当新的 (when, key) 与旧的完全相同时会导致 bug
        // 先移除再插入可以正确处理这种情况（实际是更新操作）
        if let Some(when) = expires_at {
            state.expirations.insert((when, key));
        }

        // 【知识点：锁的提前释放】
        // 在通知后台任务前先释放锁，这样：
        // - 后台任务被唤醒后可以立即获取锁
        // - 避免后台任务醒来后抢不到锁又阻塞
        // - 减少锁竞争，提高并发性能
        drop(state);

        if notify {
            // 只有需要更新等待时间时才通知后台任务
            self.shared.background_task.notify_one();
        }
    }

    /// 【知识点：发布/订阅实现】
    /// 订阅指定频道，返回 broadcast::Receiver 用于接收消息
    /// 
    /// 【流程】
    /// 1. 加锁获取 State
    /// 2. 使用 HashMap::entry API：
    ///    - Occupied：频道已存在，直接订阅（获取新的 Receiver）
    ///    - Vacant：频道不存在，创建 broadcast 通道，插入并返回 Receiver
    /// 
    /// 【知识点：broadcast::channel】
    /// - 创建容量为 1024 的有界通道
    /// - 消息被保留直到所有订阅者都接收
    /// - 满时丢弃最旧消息，防止慢消费者阻塞系统
    pub(crate) fn subscribe(&self, key: String) -> broadcast::Receiver<Bytes> {
        use std::collections::hash_map::Entry;

        let mut state = self.shared.state.lock().unwrap();

        match state.pub_sub.entry(key) {
            Entry::Occupied(e) => e.get().subscribe(),
            Entry::Vacant(e) => {
                // 创建容量为 1024 的 broadcast 通道
                // 消息会保存直到所有订阅者看到
                // 满时 publishing 会丢弃旧消息
                let (tx, rx) = broadcast::channel(1024);
                e.insert(tx);
                rx
            }
        }
    }

    /// 【知识点：消息发布】
    /// 向指定频道发布消息，返回订阅者数量
    /// 
    /// 【流程】
    /// 1. 加锁获取 State
    /// 2. 查找频道的 broadcast::Sender
    /// 3. 调用 send() 发送消息：
    ///    - 成功：返回订阅者数量
    ///    - 失败（无接收者）：返回 0
    /// 4. 频道不存在返回 0
    pub(crate) fn publish(&self, key: &str, value: Bytes) -> usize {
        let state = self.shared.state.lock().unwrap();

        state
            .pub_sub
            .get(key)
            // 发送成功返回订阅者数，无接收者返回 0
            .map(|tx| tx.send(value).unwrap_or(0))
            // 频道不存在返回 0
            .unwrap_or(0)
    }

    /// 【知识点：优雅关闭】
    /// 通知后台清理任务停止，由 DbDropGuard 的 Drop 调用
    /// 
    /// 【流程】
    /// 1. 加锁设置 shutdown = true
    /// 2. 释放锁（重要！）
    /// 3. 调用 notify_one() 唤醒后台任务
    /// 
    /// 【为什么先释放锁再通知？】
    /// 避免后台任务被唤醒后无法立即获取锁，减少锁竞争
    fn shutdown_purge_task(&self) {
        let mut state = self.shared.state.lock().unwrap();
        state.shutdown = true;

        // 先释放锁再通知，减少锁竞争
        drop(state);
        self.shared.background_task.notify_one();
    }
}

/// 【Shared 实现 - 后台任务相关方法】
impl Shared {
    /// 【知识点：过期键清理】
    /// 清理所有已过期的键，返回下一个过期时间点
    /// 
    /// 【流程详解】
    /// 1. 加锁获取 State
    /// 2. 检查 shutdown，为 true 则返回 None（通知调用者退出）
    /// 3. 【技巧】let state = &mut *state;
    ///    - lock() 返回 MutexGuard，不是 &mut State
    ///    - Rust 借用检查器无法"看穿" MutexGuard
    ///    - 先解引用再借用，获得真正的 &mut State，便于后续操作
    /// 4. 获取当前时间 now
    /// 5. 循环处理 expirations：
    ///    - 用 iter().next() 获取最早过期的键（BTreeSet 有序性）
    ///    - 如果 when > now，说明还没过期，返回 Some(when) 作为下次等待时间
    ///    - 否则已过期，从 entries 和 expirations 中移除
    /// 6. 全部清理完毕返回 None
    fn purge_expired_keys(&self) -> Option<Instant> {
        let mut state = self.state.lock().unwrap();

        if state.shutdown {
            // 数据库正在关闭，后台任务应该退出
            return None;
        }

        // 【技巧】获取真正的可变引用，让借用检查器满意
        let state = &mut *state;

        let now = Instant::now();

        // 循环清理所有已过期的键
        while let Some(&(when, ref key)) = state.expirations.iter().next() {
            if when > now {
                // 清理完成，when 是下一个键的过期时间
                // 调用者将等待到这个时间点
                return Some(when);
            }

            // 键已过期，从数据存储和过期集合中移除
            state.entries.remove(key);
            state.expirations.remove(&(when, key.clone()));
        }

        // 没有待过期的键
        None
    }

    /// 检查数据库是否正在关闭
    fn is_shutdown(&self) -> bool {
        self.state.lock().unwrap().shutdown
    }
}

/// 【State 实现 - 辅助方法】
impl State {
    /// 【知识点：获取下一个过期时间】
    /// 返回当前所有键中最早的过期时间
    /// 
    /// 【BTreeSet 的优势】
    /// - iter().next() 直接获取最小元素，O(1)（实际是 O(log n) 的查找，但常数很小）
    /// - 比线性扫描 HashMap 高效得多
    fn next_expiration(&self) -> Option<Instant> {
        self.expirations
            .iter()
            .next()
            .map(|expiration| expiration.0)
    }
}

/// 【知识点：后台任务主循环】
/// 清理过期键的后台任务，由 tokio::spawn 启动
/// 
/// 【核心逻辑】
/// 循环直到收到关闭信号：
/// 1. 调用 purge_expired_keys() 清理已过期键，获取下一个过期时间
/// 2. 【知识点：tokio::select!】
///    - 如果有下一个过期时间：
///      同时等待两个事件：
///      * time::sleep_until(when): 到下一个过期时间点
///      * shared.background_task.notified(): 被新操作唤醒
///      任一事件触发都继续循环（select! 会取消未完成的 Future）
///    - 如果没有过期键：
///      直接等待 notified()，直到有新操作唤醒
/// 3. 重复步骤 1
/// 
/// 【为什么用 select!】
/// - 高效：不需要轮询，事件驱动
/// - 响应快：新键插入时能立即响应
/// - 准确：休眠到准确的过期时间点，不会过早或过晚
async fn purge_expired_tasks(shared: Arc<Shared>) {
    // 循环直到关闭标志被设置
    while !shared.is_shutdown() {
        // 清理过期键，返回下一个过期时间点
        if let Some(when) = shared.purge_expired_keys() {
            // 【知识点：并发等待】
            // 等待下一个过期时间点或被唤醒
            // select! 宏同时等待多个 Future，哪个先完成就执行哪个分支
            // 另一个分支的 Future 会被取消（drop）
            tokio::select! {
                _ = time::sleep_until(when) => {
                    // 时间到了，继续循环清理
                }
                _ = shared.background_task.notified() => {
                    // 被唤醒（如新键插入），立即重新检查
                    // 可能需要更新等待时间
                }
            }
        } else {
            // 没有待过期的键，等待被唤醒
            shared.background_task.notified().await;
        }
    }

    debug!("清理后台任务已关闭");
}
