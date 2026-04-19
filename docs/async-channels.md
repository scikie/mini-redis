# Rust 异步通道详解：mpsc、oneshot、broadcast

本文档详细介绍 Tokio 提供的三种主要异步通道类型，并结合 mini-redis 项目中的实际应用进行讲解。

---

## 目录

1. [概述](#概述)
2. [mpsc（多生产者单消费者）](#mpsc多生产者单消费者)
3. [oneshot（一次性通道）](#oneshot一次性通道)
4. [broadcast（广播通道）](#broadcast广播通道)
5. [三种通道对比](#三种通道对比)
6. [在 mini-redis 中的实际应用](#在-mini-redis-中的实际应用)

---

## 概述

在异步 Rust 编程中，通道（Channel）是任务间通信的核心机制。Tokio 提供了多种通道类型，每种适用于不同的场景：

| 通道类型 | 发送者(Sender) | 接收者(Receiver) | 主要用途 |
|---------|---------------|-----------------|---------|
| `mpsc` | 多生产者（可克隆） | 单消费者 | 任务分发、工作队列 |
| `oneshot` | 单生产者 | 单消费者 | 请求-响应、结果传递 |
| `broadcast` | 单生产者 | 多消费者（可订阅） | 事件通知、信号广播 |

---

## mpsc（多生产者单消费者）

### 基本概念

`mpsc` 全称 **Multi-Producer Single-Consumer**（多生产者单消费者），是最常用的通道类型。

```rust
use tokio::sync::mpsc;

// 创建通道，指定缓冲区容量
let (tx, mut rx) = mpsc::channel::<String>(100);

// 发送消息
let tx2 = tx.clone();  // Sender 可以克隆，创建多个生产者
tokio::spawn(async move {
    tx.send("Hello".to_string()).await.unwrap();
});

// 接收消息
tokio::spawn(async move {
    while let Some(msg) = rx.recv().await {
        println!("收到: {}", msg);
    }
});
```

### 核心特点

1. **多生产者支持**：`Sender` 实现了 `Clone`，可以创建多个发送者
2. **单消费者限制**：只能有一个 `Receiver`，但可以通过 `tokio::sync::Mutex` 包装来共享
3. **有界缓冲区**：创建时必须指定容量，满了后 `send` 会等待
4. **异步等待**：`send` 和 `recv` 都是异步方法，需要 `.await`

### 工作原理

```
┌─────────┐     ┌─────────┐     ┌─────────┐
│ 任务 A  │     │ 任务 B  │     │ 任务 C  │
│ (Sender)│     │ (Sender)│     │ (Sender)│
└────┬────┘     └────┬────┘     └────┬────┘
     │               │               │
     └───────────────┼───────────────┘
                     │
                     ▼
            ┌─────────────────┐
            │   mpsc Channel  │
            │  (Buffer: 100)  │
            └────────┬────────┘
                     │
                     ▼
            ┌─────────────────┐
            │  任务 D         │
            │  (Receiver)     │
            └─────────────────┘
```

### 使用场景

- **工作队列**：多个生产者生成任务，单个消费者处理
- **日志收集**：多个任务发送日志，单个任务写入文件
- **结果汇总**：多个子任务发送结果，主任务收集

### 重要注意事项

```rust
use tokio::sync::mpsc;

#[tokio::main]
async fn main() {
    let (tx, mut rx) = mpsc::channel(10);
    
    // 克隆 Sender 创建多个生产者
    let tx1 = tx.clone();
    let tx2 = tx.clone();
    
    // 当所有 Sender 被 drop 后，Receiver 会收到 None
    drop(tx);
    drop(tx1);
    drop(tx2);
    
    // rx.recv().await 会返回 None，表示通道关闭
    assert!(rx.recv().await.is_none());
}
```

**关键特性**：当所有 `Sender` 都被 `drop` 后，`Receiver` 的 `recv()` 会返回 `None`，这常用于检测所有生产者已完成工作。

---

## oneshot（一次性通道）

### 基本概念

`oneshot` 是一种**单生产者单消费者**的一次性通道，只能发送**一个**值。

```rust
use tokio::sync::oneshot;

#[tokio::main]
async fn main() {
    // 创建 oneshot 通道
    let (tx, rx) = oneshot::channel::<i32>();
    
    // 发送值（只能发送一次）
    tokio::spawn(async move {
        tx.send(42).unwrap();
    });
    
    // 接收值
    let value = rx.await.unwrap();
    println!("收到: {}", value);  // 输出: 收到: 42
}
```

### 核心特点

1. **单次通信**：只能发送一个值，发送后 `Sender` 被消费
2. **无需缓冲区**：不需要指定容量，因为只能存储一个值
3. **Sender 不可克隆**：每个 `oneshot` 通道有唯一的 `Sender`
4. **接收即结束**：`Receiver` 收到值后通道自动关闭

### 工作原理

```
┌─────────┐                 ┌─────────┐
│ 任务 A  │────────────────▶│ 任务 B  │
│(Sender) │   发送单个值     │(Receiver)│
└─────────┘                 └─────────┘
      │                          │
      │  tx.send(value)          │ rx.await
      │                          │
      └───────────┬──────────────┘
                  │
                  ▼
           ┌─────────────┐
           │ oneshot通道  │
           │ (单次使用)   │
           └─────────────┘
```

### 使用场景

1. **请求-响应模式**

```rust
use tokio::sync::oneshot;
use std::collections::HashMap;

// 请求结构体，包含响应通道
struct Request {
    key: String,
    respond_to: oneshot::Sender<String>,  // 用于发送响应
}

async fn handler(mut rx: mpsc::Receiver<Request>) {
    let mut db = HashMap::new();
    db.insert("key1".to_string(), "value1".to_string());
    
    while let Some(req) = rx.recv().await {
        let response = db.get(&req.key).cloned().unwrap_or_default();
        // 通过 oneshot 发送响应
        let _ = req.respond_to.send(response);
    }
}

#[tokio::main]
async fn main() {
    let (tx, rx) = mpsc::channel(10);
    
    // 启动处理任务
    tokio::spawn(handler(rx));
    
    // 发送请求并等待响应
    let (resp_tx, resp_rx) = oneshot::channel();
    let request = Request {
        key: "key1".to_string(),
        respond_to: resp_tx,
    };
    
    tx.send(request).await.unwrap();
    let response = resp_rx.await.unwrap();
    println!("响应: {}", response);
}
```

2. **任务完成通知**

```rust
use tokio::sync::oneshot;

async fn long_running_task() -> String {
    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
    "任务完成".to_string()
}

#[tokio::main]
async fn main() {
    let (tx, rx) = oneshot::channel();
    
    tokio::spawn(async move {
        let result = long_running_task().await;
        let _ = tx.send(result);  // 通知主任务
    });
    
    // 等待任务完成通知
    let result = rx.await.unwrap();
    println!("{}", result);
}
```

3. **超时控制**

```rust
use tokio::sync::oneshot;
use tokio::time::{timeout, Duration};

#[tokio::main]
async fn main() {
    let (tx, rx) = oneshot::channel();
    
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let _ = tx.send("完成");
    });
    
    // 设置 2 秒超时
    match timeout(Duration::from_secs(2), rx).await {
        Ok(Ok(result)) => println!("成功: {}", result),
        Ok(Err(_)) => println!("发送者被 drop"),
        Err(_) => println!("超时!"),
    }
}
```

### 错误处理

```rust
use tokio::sync::oneshot;

#[tokio::main]
async fn main() {
    let (tx, rx) = oneshot::channel::<i32>();
    
    // 发送者被提前 drop，接收者会收到错误
    drop(tx);
    
    match rx.await {
        Ok(value) => println!("收到: {}", value),
        Err(_) => println!("发送者被 drop，通道关闭"),
    }
}
```

---

## broadcast（广播通道）

### 基本概念

`broadcast` 是一种**一对多**的广播通道，一个发送者可以将消息发送给多个接收者。

```rust
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
    // 创建广播通道，容量为 16
    let (tx, _rx) = broadcast::channel::<String>(16);
    
    // 多个接收者订阅
    let mut rx1 = tx.subscribe();
    let mut rx2 = tx.subscribe();
    let mut rx3 = tx.subscribe();
    
    // 发送消息，所有订阅者都能收到
    tx.send("Hello, World!".to_string()).unwrap();
    
    // 所有接收者都收到相同的消息
    assert_eq!(rx1.recv().await.unwrap(), "Hello, World!");
    assert_eq!(rx2.recv().await.unwrap(), "Hello, World!");
    assert_eq!(rx3.recv().await.unwrap(), "Hello, World!");
}
```

### 核心特点

1. **一对多广播**：一个发送者，多个接收者，所有接收者收到相同消息
2. **动态订阅**：接收者可以随时通过 `subscribe()` 加入
3. **有界缓冲区**：有容量限制，满了会丢弃旧消息
4. **Lag Error**：接收者处理太慢会收到滞后错误

### 工作原理

```
                         ┌─────────────────┐
                         │   任务 A        │
                         │ (broadcast::    │
                         │    Sender)      │
                         └────────┬────────┘
                                  │ 发送消息
                                  ▼
                    ┌─────────────────────────────┐
                    │      broadcast Channel      │
                    │      (Buffer: 16)           │
                    └─────────────┬───────────────┘
                                  │
              ┌───────────────────┼───────────────────┐
              │                   │                   │
              ▼                   ▼                   ▼
     ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐
     │   任务 B        │ │   任务 C        │ │   任务 D        │
     │ (subscribe)     │ │ (subscribe)     │ │ (subscribe)     │
     └─────────────────┘ └─────────────────┘ └─────────────────┘
```

### 使用场景

1. **优雅关闭信号**

```rust
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
    let (shutdown_tx, _) = broadcast::channel::<()>(1);
    
    // 启动多个工作线程
    for i in 0..5 {
        let mut rx = shutdown_tx.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    // 正常工作...
                    _ = tokio::time::sleep(tokio::time::Duration::from_secs(1)) => {
                        println!("任务 {} 工作中...", i);
                    }
                    // 等待关闭信号
                    _ = rx.recv() => {
                        println!("任务 {} 收到关闭信号", i);
                        break;
                    }
                }
            }
        });
    }
    
    // 模拟运行一段时间
    tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
    
    // 发送关闭信号，所有任务都会收到
    println!("发送关闭信号...");
    let _ = shutdown_tx.send(());
    
    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
}
```

2. **发布/订阅模式（Pub/Sub）**

```rust
use tokio::sync::broadcast;
use bytes::Bytes;

struct PubSub {
    sender: broadcast::Sender<Bytes>,
}

impl PubSub {
    fn new() -> Self {
        let (sender, _) = broadcast::channel(1024);
        Self { sender }
    }
    
    fn subscribe(&self) -> broadcast::Receiver<Bytes> {
        self.sender.subscribe()
    }
    
    fn publish(&self, message: Bytes) -> usize {
        // 返回订阅者数量
        self.sender.send(message).unwrap_or(0)
    }
}

#[tokio::main]
async fn main() {
    let pubsub = PubSub::new();
    
    // 创建订阅者
    let mut rx1 = pubsub.subscribe();
    let mut rx2 = pubsub.subscribe();
    
    // 发布消息
    pubsub.publish(Bytes::from_static(b"Hello, Subscribers!"));
    
    // 两个订阅者都收到消息
    let msg1 = rx1.recv().await.unwrap();
    let msg2 = rx2.recv().await.unwrap();
    
    assert_eq!(msg1, msg2);
}
```

### Lag Error（滞后错误）

```rust
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
    // 创建容量为 2 的广播通道
    let (tx, mut rx) = broadcast::channel::<i32>(2);
    
    // 发送超过容量的消息
    tx.send(1).unwrap();
    tx.send(2).unwrap();
    tx.send(3).unwrap();  // 消息 1 被丢弃
    tx.send(4).unwrap();  // 消息 2 被丢弃
    
    // 接收者尝试接收
    match rx.recv().await {
        Ok(v) => println!("收到: {}", v),
        Err(broadcast::error::RecvError::Lagged(n)) => {
            println!("滞后了 {} 条消息", n);
        }
        Err(broadcast::error::RecvError::Closed) => {
            println!("通道关闭");
        }
    }
}
```

**避免 Lag Error 的策略**：
1. 增大道缓冲区容量
2. 接收者及时处理消息
3. 使用 `resubscribe()` 重新订阅，跳过堆积的消息

---

## 三种通道对比

| 特性 | mpsc | oneshot | broadcast |
|-----|------|---------|-----------|
| **生产者数量** | 多（Sender 可克隆） | 单（Sender 唯一） | 单（Sender 唯一） |
| **消费者数量** | 单 | 单 | 多（动态订阅） |
| **消息数量** | 多（流式） | 单（一次性） | 多（广播） |
| **缓冲区** | 有界（必须指定） | 无（仅1个值） | 有界（必须指定） |
| **消息传递** | 负载均衡（只有一个接收者） | 点对点 | 广播（所有接收者） |
| **关闭检测** | 所有 Sender drop 后 Receiver 收 None | Sender drop 后 Receiver 收 Err | Sender drop 后所有 Receiver 收 Err |
| **典型场景** | 任务队列、日志收集 | 请求响应、结果返回 | 信号通知、发布订阅 |

---

## 在 mini-redis 中的实际应用

### 1. broadcast - 优雅关闭信号

**文件**: `src/shutdown.rs` 和 `src/server.rs`

```rust
// server.rs
let (notify_shutdown, _) = broadcast::channel(1);

// 每个 Handler 订阅关闭信号
let handler = Handler {
    shutdown: Shutdown::new(self.notify_shutdown.subscribe()),
    // ...
};

// 关闭时发送信号
info!("shutting down");
drop(notify_shutdown);  // 触发所有订阅者的关闭
```

**为什么使用 broadcast**：
- 服务器需要同时通知所有连接处理任务关闭
- 每个 Handler 独立监听关闭信号
- 天然支持一对多通知，无需管理多个 Sender

### 2. mpsc - 等待所有连接完成

**文件**: `src/server.rs`

```rust
// 创建 mpsc 通道
let (shutdown_complete_tx, mut shutdown_complete_rx) = mpsc::channel(1);

// 每个 Handler 持有一个 Sender 的克隆
let handler = Handler {
    _shutdown_complete: self.shutdown_complete_tx.clone(),
    // ...
};

// 关闭流程
drop(shutdown_complete_tx);  // 主线程 drop 自己的 Sender

// 等待所有 Handler 的 Sender 被 drop
let _ = shutdown_complete_rx.recv().await;
```

**为什么使用 mpsc**：
- 利用 "所有 Sender drop 后 Receiver 收 None" 的特性
- 追踪所有 Handler 任务的生命周期
- 确保优雅关闭时所有请求都处理完毕

### 3. broadcast - 发布/订阅功能

**文件**: `src/db.rs`

```rust
pub(crate) fn subscribe(&self, key: String) -> broadcast::Receiver<Bytes> {
    let mut state = self.shared.state.lock().unwrap();
    
    match state.pub_sub.entry(key) {
        Entry::Occupied(e) => e.get().subscribe(),
        Entry::Vacant(e) => {
            let (tx, rx) = broadcast::channel(1024);
            e.insert(tx);
            rx
        }
    }
}

pub(crate) fn publish(&self, key: &str, value: Bytes) -> usize {
    let state = self.shared.state.lock().unwrap();
    
    state
        .pub_sub
        .get(key)
        .map(|tx| tx.send(value).unwrap_or(0))
        .unwrap_or(0)
}
```

**为什么使用 broadcast**：
- Redis 的 Pub/Sub 需要一对多消息分发
- 每个订阅者独立接收消息
- 频道可以动态创建和销毁

---

## 总结

选择合适的通道类型是设计异步系统的重要决策：

1. **使用 mpsc 当**：
   - 需要任务队列或工作池
   - 多个生产者向一个消费者发送数据
   - 需要利用 "所有 Sender drop 检测" 特性

2. **使用 oneshot 当**：
   - 只需要单次通信
   - 实现请求-响应模式
   - 需要等待异步任务完成并获取结果

3. **使用 broadcast 当**：
   - 需要将消息发送给多个接收者
   - 实现信号通知（如优雅关闭）
   - 实现发布/订阅模式

理解这三种通道的特点和适用场景，将帮助你设计出高效、可靠的异步 Rust 应用程序。
