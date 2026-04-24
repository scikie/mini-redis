# tokio::sync::Semaphore 详解

## 概述

`tokio::sync::Semaphore` 是 Tokio 提供的异步信号量，用于限制并发访问资源的数量。它是一种经典的同步原语，通过许可（permits）机制控制同时访问某一资源的任务数量。

## 核心特性

- **异步获取许可**：配合 `await` 实现非阻塞等待
- **可配置许可数量**：创建时指定最大许可数
- **许可可增减**：运行时可以增加或减少许可数量
- **公平调度**：等待者按先进先出顺序获取许可

## 基本用法

### 1. 创建 Semaphore

```rust
use tokio::sync::Semaphore;

// 创建具有 5 个许可的信号量
let semaphore = Semaphore::new(5);
```

### 2. 获取和释放许可

```rust
use tokio::sync::Semaphore;

let semaphore = Semaphore::new(3);

// 获取一个许可（异步等待）
let permit = semaphore.acquire().await.unwrap();

// 使用受保护的资源...
// permit 在 drop 时自动释放许可

// 或者手动释放
drop(permit);
```

### 3. 获取多个许可

```rust
use tokio::sync::Semaphore;

let semaphore = Semaphore::new(10);

// 一次获取 3 个许可
let permit = semaphore.acquire_many(3).await.unwrap();
```

### 4. 尝试获取（非阻塞）

```rust
use tokio::sync::Semaphore;

let semaphore = Semaphore::new(2);

// 非阻塞尝试获取
match semaphore.try_acquire() {
    Ok(permit) => {
        // 成功获取许可
    }
    Err(_) => {
        // 没有可用许可
    }
}
```

## 典型应用场景

### 场景 1：限制并发任务数量

```rust
use tokio::sync::Semaphore;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    let semaphore = Arc::new(Semaphore::new(3)); // 最多 3 个并发
    let mut handles = vec![];

    for i in 0..10 {
        let sem = semaphore.clone();
        let handle = tokio::spawn(async move {
            // 等待获取许可
            let _permit = sem.acquire().await.unwrap();
            
            println!("任务 {} 开始执行", i);
            tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
            println!("任务 {} 完成", i);
            
            // _permit 在这里 drop，自动释放许可
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.await.unwrap();
    }
}
```

### 场景 2：数据库连接池

```rust
use tokio::sync::Semaphore;
use std::sync::Arc;

struct ConnectionPool {
    semaphore: Arc<Semaphore>,
    // 连接存储...
}

impl ConnectionPool {
    fn new(max_connections: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_connections)),
        }
    }

    async fn get_connection(&self) -> ConnectionGuard {
        let permit = self.semaphore.acquire().await.unwrap();
        let conn = self.create_connection().await;
        ConnectionGuard { conn, permit }
    }

    async fn create_connection(&self) -> Connection {
        // 创建实际连接
        Connection {}
    }
}

struct Connection {
    // 连接实现
}

struct ConnectionGuard {
    conn: Connection,
    #[allow(dead_code)]
    permit: tokio::sync::SemaphorePermit<'static>,
}

#[tokio::main]
async fn main() {
    let pool = Arc::new(ConnectionPool::new(5));
    
    let mut handles = vec![];
    for _ in 0..20 {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            let _conn = pool.get_connection().await;
            // 使用连接...
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }));
    }
    
    for h in handles {
        h.await.unwrap();
    }
}
```

### 场景 3：限流器（Rate Limiter）

```rust
use tokio::sync::Semaphore;
use std::sync::Arc;

struct RateLimiter {
    semaphore: Arc<Semaphore>,
}

impl RateLimiter {
    fn new(max_concurrent: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrent)),
        }
    }

    async fn acquire(&self) -> tokio::sync::SemaphorePermit<'static> {
        self.semaphore.acquire().await.unwrap()
    }
}

#[tokio::main]
async fn main() {
    let limiter = Arc::new(RateLimiter::new(5));
    
    // HTTP 请求处理
    async fn handle_request(limiter: Arc<RateLimiter>, id: u32) {
        let _permit = limiter.acquire().await;
        println!("处理请求 {}", id);
        // 处理请求...
    }
}
```

### 场景 4：资源批量处理

```rust
use tokio::sync::Semaphore;

#[tokio::main]
async fn main() {
    // 限制最多使用 4 个 CPU 核心
    let semaphore = Semaphore::new(4);
    
    let data = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    
    for chunk in data.chunks(2) {
        // 每个任务需要 2 个许可（对应 2 个核心）
        let _permit = semaphore.acquire_many(2).await.unwrap();
        
        tokio::spawn(async move {
            // 并行处理 chunk
            for &item in chunk {
                println!("处理: {}", item);
            }
        });
    }
}
```

## API 详解

### `Semaphore::new(n)`

创建具有 `n` 个许可的信号量。

```rust
let sem = Semaphore::new(5);  // 5 个许可可用
```

### `Semaphore::new_const(n)`

常量创建，可用于静态变量。

```rust
static SEMAPHORE: Semaphore = Semaphore::const_new(5);
```

### `acquire().await`

异步获取一个许可，如果没有可用许可则等待。

```rust
let permit = sem.acquire().await?;
// 使用资源...
// permit drop 时自动释放
```

### `acquire_many(n).await`

一次获取 `n` 个许可。

```rust
let permit = sem.acquire_many(3).await?;
```

### `try_acquire()`

非阻塞尝试获取一个许可。

```rust
match sem.try_acquire() {
    Ok(permit) => println!("获取成功"),
    Err(_) => println!("没有可用许可"),
}
```

### `try_acquire_many(n)`

非阻塞尝试获取 `n` 个许可。

```rust
match sem.try_acquire_many(2) {
    Ok(permit) => println!("获取成功"),
    Err(_) => println!("许可不足"),
}
```

### `add_permits(n)`

增加 `n` 个许可，可以动态扩容。

```rust
let sem = Semaphore::new(5);
sem.add_permits(3);  // 现在有 8 个许可
```

### `forget()`

消费许可但不释放，永久减少可用许可数。

```rust
let permit = sem.acquire().await?;
permit.forget();  // 许可不会归还，总许可数减 1
```

### `available_permits()`

返回当前可用许可数。

```rust
let sem = Semaphore::new(5);
println!("可用许可: {}", sem.available_permits());  // 输出: 5
```

## OwnedSemaphorePermit

当需要在跨任务传递许可时，使用 `OwnedSemaphorePermit`：

```rust
use tokio::sync::Semaphore;
use std::sync::Arc;

#[tokio::main]
async fn main() {
    let semaphore = Arc::new(Semaphore::new(3));
    
    // 获取 Owned 许可，可以 'static 生命周期
    let permit = semaphore.clone().acquire_owned().await.unwrap();
    
    // 可以传递到另一个任务
    tokio::spawn(async move {
        // 使用 permit...
        drop(permit);  // 在这里释放
    });
}
```

### Owned API 列表

| 方法 | 返回类型 | 说明 |
|------|----------|------|
| `acquire_owned().await` | `OwnedSemaphorePermit` | 获取一个许可（owned） |
| `try_acquire_owned()` | `OwnedSemaphorePermit` | 尝试获取（owned） |
| `acquire_many_owned(n).await` | `OwnedSemaphorePermit` | 获取多个许可（owned） |
| `try_acquire_many_owned(n)` | `OwnedSemaphorePermit` | 尝试获取多个（owned） |

## 与其他同步原语对比

| 特性 | Semaphore | Mutex | RwLock |
|------|-----------|-------|--------|
| **保护目标** | 限制并发数量 | 互斥访问 | 读写分离 |
| **同时访问者** | 可配置多个 | 仅一个 | 多读或单写 |
| **数据关联** | 无 | 有 | 有 |
| **典型场景** | 连接池、限流 | 临界区保护 | 读多写少 |

## 常见模式

### 模式 1：RAII 风格资源管理

```rust
use tokio::sync::Semaphore;
use std::sync::Arc;

struct LimitedResource {
    semaphore: Arc<Semaphore>,
    // 其他资源...
}

impl LimitedResource {
    async fn access(&self) -> ResourceGuard<'_> {
        let permit = self.semaphore.acquire().await.unwrap();
        ResourceGuard { 
            resource: self, 
            permit,
        }
    }
}

struct ResourceGuard<'a> {
    resource: &'a LimitedResource,
    #[allow(dead_code)]
    permit: tokio::sync::SemaphorePermit<'a>,
}
```

### 模式 2：超时获取

```rust
use tokio::sync::Semaphore;
use tokio::time::{timeout, Duration};

async fn acquire_with_timeout(
    sem: &Semaphore, 
    duration: Duration
) -> Option<tokio::sync::SemaphorePermit<'_>> {
    match timeout(duration, sem.acquire()).await {
        Ok(Ok(permit)) => Some(permit),
        _ => None,
    }
}
```

### 模式 3：动态调整容量

```rust
use tokio::sync::Semaphore;

struct DynamicPool {
    semaphore: Semaphore,
    max_permits: std::sync::atomic::AtomicUsize,
}

impl DynamicPool {
    fn new(initial: usize) -> Self {
        Self {
            semaphore: Semaphore::new(initial),
            max_permits: std::sync::atomic::AtomicUsize::new(initial),
        }
    }

    fn increase_capacity(&self, n: usize) {
        self.semaphore.add_permits(n);
        self.max_permits.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
    }

    fn decrease_capacity(&self) {
        // 获取并遗忘许可来减少容量
        if let Ok(permit) = self.semaphore.try_acquire() {
            permit.forget();
            self.max_permits.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}
```

## 注意事项

### 1. 许可数量可以为零

```rust
let sem = Semaphore::new(0);  // 初始无许可
// 所有 acquire() 调用都会阻塞，直到 add_permits()
```

### 2. 获取超过总数的许可会死锁

```rust
let sem = Semaphore::new(5);
// 错误：永远无法获取 10 个许可
// sem.acquire_many(10).await;  // 死锁！
```

### 3. forget 永久消耗许可

```rust
let sem = Semaphore::new(5);
let permit = sem.acquire().await.unwrap();
permit.forget();  // 现在只剩 4 个许可
```

### 4. 信号量关闭后 acquire 返回错误

```rust
use tokio::sync::Semaphore;

let sem = Semaphore::new(5);
sem.close();  // 关闭信号量

match sem.acquire().await {
    Ok(permit) => { /* 成功 */ }
    Err(_) => { /* 信号量已关闭 */ }
}
```

## 完整示例：并发下载器

```rust
use tokio::sync::Semaphore;
use std::sync::Arc;

async fn download(url: &str) -> Vec<u8> {
    println!("开始下载: {}", url);
    tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
    println!("下载完成: {}", url);
    vec![]
}

#[tokio::main]
async fn main() {
    let urls = vec![
        "https://example.com/1",
        "https://example.com/2",
        "https://example.com/3",
        "https://example.com/4",
        "https://example.com/5",
    ];

    // 限制最多 2 个并发下载
    let semaphore = Arc::new(Semaphore::new(2));
    let mut handles = vec![];

    for url in urls {
        let sem = semaphore.clone();
        let url = url.to_string();
        
        let handle = tokio::spawn(async move {
            let _permit = sem.acquire().await.unwrap();
            download(&url).await
        });
        handles.push(handle);
    }

    let results: Vec<Vec<u8>> = handles
        .into_iter()
        .map(|h| futures::executor::block_on(h).unwrap())
        .collect();
    
    println!("下载了 {} 个文件", results.len());
}
```

## 最佳实践

1. **使用 Arc 共享**：多任务共享时使用 `Arc<Semaphore>`
2. **RAII 风格释放**：让 permit 自动 drop 释放，避免忘记释放
3. **合理设置许可数**：根据资源容量设置，如连接池大小
4. **配合 timeout**：避免无限等待
5. **关闭信号量**：优雅关闭时调用 `close()` 唤醒所有等待者

## 总结

`tokio::sync::Semaphore` 是控制并发的利器，适用于：

- 限制同时访问资源的任务数量
- 实现连接池
- 实现限流器
- 控制并发度

与 Mutex 不同，Semaphore 不保护特定数据，而是控制访问数量。合理使用 Semaphore 可以有效管理系统资源，防止过载。
