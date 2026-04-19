# tokio::sync::Notify 详解

## 概述

`tokio::sync::Notify` 是 Tokio 提供的异步条件变量，用于实现任务间的通知机制。它是一种轻量级的同步原语，允许一个任务通知另一个或多个等待中的任务。

## 核心特性

- **异步通知**：配合 `await` 实现非阻塞等待
- **两种通知模式**：`notify_one()` 通知单个等待者，`notify_waiters()` 通知所有等待者
- **内存效率高**：内部不需要分配内存
- **无锁竞争**：等待者列表管理高效

## 基本用法

### 1. 创建 Notify

```rust
use tokio::sync::Notify;
use std::sync::Arc;

let notify = Arc::new(Notify::new());
```

### 2. 等待通知

```rust
// 异步等待通知
notify.notified().await;
println!("收到通知！");
```

### 3. 发送通知

```rust
// 通知一个等待者
notify.notify_one();

// 通知所有等待者
notify.notify_waiters();
```

## 典型应用场景

### 场景 1：任务间简单同步

```rust
use tokio::sync::Notify;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    let notify = Arc::new(Notify::new());
    let notify2 = notify.clone();

    // 生成等待任务
    tokio::spawn(async move {
        println!("任务开始等待...");
        notify2.notified().await;
        println!("任务收到通知，继续执行！");
    });

    // 模拟工作
    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
    
    // 发送通知
    notify.notify_one();
    
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
}
```

### 场景 2：关闭信号

Notify 常用于实现优雅关闭机制：

```rust
use tokio::sync::Notify;
use std::sync::Arc;

struct Worker {
    shutdown: Arc<Notify>,
}

impl Worker {
    async fn run(&self) {
        loop {
            // 在工作循环中检查关闭信号
            tokio::select! {
                _ = self.shutdown.notified() => {
                    println!("收到关闭信号，退出...");
                    break;
                }
                _ = do_work() => {
                    println!("完成一项工作");
                }
            }
        }
    }
}

async fn do_work() {
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
}

#[tokio::main]
async fn main() {
    let shutdown = Arc::new(Notify::new());
    let worker = Worker { shutdown: shutdown.clone() };

    // 启动工作任务
    let handle = tokio::spawn(async move {
        worker.run().await;
    });

    // 运行一段时间后关闭
    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
    shutdown.notify_one();

    handle.await.unwrap();
}
```

## 在 mini-redis 中的应用

在 mini-redis 项目中，`Notify` 用于实现键过期清理的后台任务通知机制。

### 使用位置

文件：`src/db.rs`

```rust
use tokio::sync::{broadcast, Notify};

pub(crate) struct Shared {
    // ... 其他字段
    /// 通知后台任务有新工作
    background_task: Notify,
}
```

### 实现原理

1. **后台任务初始化**

```rust
impl Db {
    pub(crate) fn new() -> Db {
        let shared = Arc::new(Shared {
            // ...
            background_task: Notify::new(),
        });

        // 启动后台清理任务
        tokio::spawn(purge_expired_tasks(shared.clone()));

        Db { shared }
    }
}
```

2. **后台任务主循环**

```rust
async fn purge_expired_tasks(shared: Arc<Shared>) {
    while !shared.is_shutdown() {
        // 清理过期键，返回下一个过期时间点
        if let Some(when) = shared.purge_expired_keys() {
            // 同时等待：到时间点 或 被通知唤醒
            tokio::select! {
                _ = time::sleep_until(when) => {
                    // 时间到了，继续循环清理
                }
                _ = shared.background_task.notified() => {
                    // 被唤醒，可能有新的键需要处理
                }
            }
        } else {
            // 没有过期键，等待被唤醒
            shared.background_task.notified().await;
        }
    }
}
```

3. **插入新键时通知后台任务**

```rust
impl Db {
    pub(crate) fn set_expires(&self, key: String, value: Bytes, expire: Duration) {
        let mut state = self.shared.state.lock().unwrap();
        
        state.entries.insert(key.clone(), Entry { data: value, expires_at: Some(Instant::now() + expire) });
        state.expirations.insert((Instant::now() + expire, key));
        
        // 释放锁后再通知，避免后台任务醒来后无法立即获取锁
        drop(state);
        self.shared.background_task.notify_one();
    }
}
```

4. **关闭时通知后台任务退出**

```rust
impl DbDropGuard {
    fn shutdown_purge_task(&self) {
        let mut state = self.shared.state.lock().unwrap();
        state.shutdown = true;
        
        drop(state);
        self.shared.background_task.notify_one();
    }
}
```

### 设计要点

1. **先释放锁再通知**：避免通知后后台任务立即醒来却无法获取锁，减少锁竞争

2. **使用 `tokio::select!`**：同时等待多个事件，既能及时响应新插入的键，又能在指定时间清理过期键

3. **配合 shutdown 标志**：通知只是唤醒信号，真正的关闭判断通过 `shutdown` 布尔值实现

## API 详解

### `Notify::new()`

创建新的 Notify 实例。

```rust
let notify = Notify::new();
```

### `notified().await`

返回一个 Future，等待直到被通知。每个调用返回独立的等待许可。

```rust
notify.notified().await;
```

### `notify_one()`

通知一个等待者。如果没有等待者，则通知会被保存，下一个调用 `notified()` 的任务会立即返回。

```rust
notify.notify_one();
```

### `notify_waiters()`

通知所有当前等待者。与 `notify_one()` 不同，如果没有等待者，通知不会被保存。

```rust
notify.notify_waiters();
```

## Notify vs 其他同步原语

| 特性 | Notify | oneshot | broadcast | mpsc |
|------|--------|---------|-----------|------|
| 方向 | 单向通知 | 单向一次性 | 多生产者多消费者 | 多生产者单消费者 |
| 数据传递 | 无 | 有（一次） | 有 | 有 |
| 适用场景 | 信号通知 | 一次性结果传递 | 广播消息 | 队列消息 |
| 内存开销 | 极小 | 小 | 较大 | 中等 |

## 注意事项

1. **与 Mutex 的配合**：先释放锁再通知，避免死锁和性能问题

```rust
// 正确做法
let mut state = mutex.lock().unwrap();
state.shutdown = true;
drop(state);  // 先释放锁
notify.notify_one();  // 再通知

// 错误做法（可能导致性能问题）
let mut state = mutex.lock().unwrap();
state.shutdown = true;
notify.notify_one();  // 锁还未释放
// state 在这里 drop，但通知的任务可能已醒来并在等待锁
```

2. **通知不会丢失**：`notify_one()` 的通知会被保存，即使没有等待者

```rust
notify.notify_one();  // 通知被保存

// 稍后...
notify.notified().await;  // 立即返回，使用之前的通知
```

3. **多次通知的叠加**：多次 `notify_one()` 调用会被合并

```rust
notify.notify_one();
notify.notify_one();
notify.notify_one();  // 只有第一个通知会被消费

notify.notified().await;  // 立即返回
notify.notified().await;  // 继续等待
```

## 最佳实践

1. **用于信号通知，不传数据**：如果需要传递数据，使用 channel
2. **配合 Arc 使用**：在多任务间共享时，用 `Arc<Notify>`
3. **使用 tokio::select!**：在复杂场景下同时等待多个事件
4. **先释放锁再通知**：避免锁竞争

## 总结

`tokio::sync::Notify` 是一个轻量级、高效的异步通知机制，非常适合以下场景：

- 任务间简单信号通知
- 后台任务的唤醒机制
- 优雅关闭信号
- 配合 `tokio::select!` 实现事件驱动

在 mini-redis 中，它作为过期键清理后台任务的核心通知机制，确保后台任务能及时响应新键插入和关闭请求。
