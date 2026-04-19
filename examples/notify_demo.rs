//! Notify 使用示例
//!
//! 运行方式: cargo run --example notify_demo

#![warn(rust_2018_idioms)]

use tokio::sync::Notify;
use std::sync::Arc;
use tokio::time::{sleep, Duration};

// 示例 1: 基础通知
async fn example1_basic() {
    println!("\n=== 示例 1: 基础通知机制 ===\n");
    
    let notify = Arc::new(Notify::new());
    let notify2 = notify.clone();

    let handle = tokio::spawn(async move {
        println!("  [任务] 开始等待...");
        notify2.notified().await;
        println!("  [任务] 收到通知！");
    });

    println!("  [主] 1秒后发送通知");
    sleep(Duration::from_secs(1)).await;
    notify.notify_one();

    handle.await.unwrap();
    println!("  [主] 示例完成");
}

// 示例 2: 通知保存
async fn example2_persist() {
    println!("\n=== 示例 2: 通知保存特性 ===\n");
    
    let notify = Arc::new(Notify::new());
    
    println!("  [主] 先发送通知（无等待者）");
    notify.notify_one();
    
    println!("  [主] 再等待（应立即返回）");
    notify.notified().await;
    println!("  [主] 立即收到之前保存的通知！");
}

// 示例 3: notify_waiters 通知所有
async fn example3_notify_all() {
    println!("\n=== 示例 3: notify_waiters() 通知所有 ===\n");
    
    let notify = Arc::new(Notify::new());
    
    let handles: Vec<_> = (1..=3).map(|i| {
        let n = notify.clone();
        tokio::spawn(async move {
            println!("  [Task-{}] 等待中...", i);
            n.notified().await;
            println!("  [Task-{}] 收到通知！", i);
        })
    }).collect();

    sleep(Duration::from_millis(100)).await;
    println!("\n  [主] 发送 notify_waiters()");
    notify.notify_waiters();

    for h in handles {
        h.await.unwrap();
    }
    println!("  [主] 所有任务完成");
}

// 示例 4: 模拟后台任务关闭
async fn example4_shutdown() {
    println!("\n=== 示例 4: 后台任务关闭信号 ===\n");
    
    let shutdown = Arc::new(Notify::new());
    let shutdown2 = shutdown.clone();

    let handle = tokio::spawn(async move {
        println!("  [后台任务] 启动");
        let mut count = 0;
        
        loop {
            tokio::select! {
                _ = shutdown2.notified() => {
                    println!("  [后台任务] 收到关闭信号");
                    break;
                }
                _ = sleep(Duration::from_millis(300)) => {
                    count += 1;
                    println!("  [后台任务] 工作 {} 完成", count);
                }
            }
        }
        println!("  [后台任务] 已停止");
    });

    sleep(Duration::from_secs(2)).await;
    println!("\n  [主] 发送关闭信号");
    shutdown.notify_one();

    handle.await.unwrap();
    println!("  [主] 示例完成");
}

#[tokio::main]
async fn main() {
    println!("========================================");
    println!("  tokio::sync::Notify 示例");
    println!("========================================");

    example1_basic().await;
    example2_persist().await;
    example3_notify_all().await;
    example4_shutdown().await;

    println!("\n========================================");
    println!("  所有示例完成！");
    println!("========================================");
}
