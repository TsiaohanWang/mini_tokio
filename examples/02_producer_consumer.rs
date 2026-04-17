//! 示例 2：生产者-消费者模式
//!
//! 展示 Mini-Tokio 如何协调并发任务，实现经典的生产者-消费者模式。
//! 包含：
//! 1. 有界队列（模拟 Channel）
//! 2. 多个生产者并发生产数据
//! 3. 多个消费者并发处理数据
//! 4. 使用 yield_now 实现公平调度
//! 5. 优雅关闭和资源清理

use mini_tokio::combinators::{join, yield_now};
#[allow(unused_imports)]
use mini_tokio::executor::{block_on, MiniTokio, Spawner};
use mini_tokio::timer::Delay;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// =============================================================================
// 有界队列（简化版 Channel）
// =============================================================================

/// 线程安全的有界队列，用于生产者和消费者之间的通信
struct BoundedQueue<T> {
    queue: Mutex<VecDeque<T>>,
    capacity: usize,
    produced_count: AtomicUsize,
    consumed_count: AtomicUsize,
    shutdown: AtomicBool,
}

impl<T> BoundedQueue<T> {
    fn new(capacity: usize) -> Self {
        BoundedQueue {
            queue: Mutex::new(VecDeque::with_capacity(capacity)),
            capacity,
            produced_count: AtomicUsize::new(0),
            consumed_count: AtomicUsize::new(0),
            shutdown: AtomicBool::new(false),
        }
    }

    /// 生产者：尝试放入数据，如果队列满则等待
    fn push(&self, item: T) -> Result<(), T> {
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(item); // 队列已关闭
        }

        let mut queue = self.queue.lock().unwrap();
        if queue.len() < self.capacity {
            queue.push_back(item);
            self.produced_count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        } else {
            Err(item) // 队列满
        }
    }

    /// 消费者：尝试取出数据，如果队列空则等待
    fn pop(&self) -> Option<T> {
        let mut queue = self.queue.lock().unwrap();
        if let Some(item) = queue.pop_front() {
            self.consumed_count.fetch_add(1, Ordering::SeqCst);
            Some(item)
        } else {
            None
        }
    }

    /// 关闭队列，不再接受新数据
    fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// 获取统计信息
    fn stats(&self) -> (usize, usize, usize) {
        let queue_len = self.queue.lock().unwrap().len();
        let produced = self.produced_count.load(Ordering::SeqCst);
        let consumed = self.consumed_count.load(Ordering::SeqCst);
        (queue_len, produced, consumed)
    }
}

// =============================================================================
// 生产者任务
// =============================================================================

/// 生产者：生成数据并放入队列
async fn producer_task(
    id: usize,
    queue: Arc<BoundedQueue<String>>,
    items_to_produce: usize,
    delay_ms: u64,
) {
    println!("  [生产者 {}] 启动，将生产 {} 个项", id, items_to_produce);

    for i in 0..items_to_produce {
        // 模拟生产数据需要时间
        Delay::new(Duration::from_millis(delay_ms)).await;

        let item = format!("生产者{}-项{}", id, i + 1);

        // 尝试放入队列，如果满则重试
        let mut retry_count = 0;
        loop {
            match queue.push(item.clone()) {
                Ok(()) => {
                    if retry_count > 0 {
                        println!(
                            "  [生产者 {}] 放入成功 (重试 {} 次): {}",
                            id, retry_count, item
                        );
                    } else {
                        println!("  [生产者 {}] 放入: {}", id, item);
                    }
                    break;
                }
                Err(_) => {
                    // 队列满，让出执行权给消费者
                    retry_count += 1;
                    if retry_count % 5 == 0 {
                        println!("  [生产者 {}] 队列满，等待中... (重试 {})", id, retry_count);
                    }
                    yield_now().await;
                }
            }
        }

        // 偶尔让出执行权，避免饿死其他任务
        if i % 3 == 0 {
            yield_now().await;
        }
    }

    println!("  [生产者 {}] 完成，共生产 {} 个项", id, items_to_produce);
}

// =============================================================================
// 消费者任务
// =============================================================================

/// 消费者：从队列取出并处理数据
async fn consumer_task(
    id: usize,
    queue: Arc<BoundedQueue<String>>,
    processed_count: Arc<AtomicUsize>,
    shutdown_signal: Arc<AtomicBool>,
) {
    println!("  [消费者 {}] 启动", id);

    let mut processed = 0;
    let mut empty_cycles = 0;

    loop {
        // 检查是否应该退出
        if shutdown_signal.load(Ordering::SeqCst) && queue.queue.lock().unwrap().is_empty() {
            println!("  [消费者 {}] 收到关闭信号且队列空，退出", id);
            break;
        }

        // 尝试取出数据
        if let Some(item) = queue.pop() {
            empty_cycles = 0;
            processed += 1;

            // 模拟处理数据需要时间
            let process_time = (item.len() % 30) as u64 + 10; // 10-40ms
            Delay::new(Duration::from_millis(process_time)).await;

            println!("  [消费者 {}] 处理: {} (耗时 {}ms)", id, item, process_time);
            processed_count.fetch_add(1, Ordering::SeqCst);

            // 偶尔让出执行权
            if processed % 4 == 0 {
                yield_now().await;
            }
        } else {
            // 队列空
            empty_cycles += 1;
            if empty_cycles > 10 {
                // 长时间空队列，让出更多执行权
                yield_now().await;
                empty_cycles = 0;
            } else {
                // 短暂等待后重试
                Delay::new(Duration::from_millis(5)).await;
            }
        }
    }

    println!("  [消费者 {}] 退出，共处理 {} 个项", id, processed);
}

// =============================================================================
// 监控任务
// =============================================================================

/// 监控队列状态，定期报告统计信息
async fn monitor_task(
    queue: Arc<BoundedQueue<String>>,
    shutdown_signal: Arc<AtomicBool>,
    report_interval_ms: u64,
) {
    println!("  [监控器] 启动");

    let mut last_report = Instant::now();
    let mut last_stats = (0, 0, 0);

    while !shutdown_signal.load(Ordering::SeqCst) {
        Delay::new(Duration::from_millis(report_interval_ms)).await;

        let (queue_len, produced, consumed) = queue.stats();
        let current_stats = (queue_len, produced, consumed);

        // 只在统计信息变化时报告
        if current_stats != last_stats || last_report.elapsed() > Duration::from_secs(5) {
            let utilization = (queue_len as f32 / queue.capacity as f32) * 100.0;
            println!(
                "  [监控器] 队列: {}/{} ({:.1}%) | 生产: {} | 消费: {} | 积压: {}",
                queue_len,
                queue.capacity,
                utilization,
                produced,
                consumed,
                produced.saturating_sub(consumed)
            );
            last_stats = current_stats;
            last_report = Instant::now();
        }
    }

    println!("  [监控器] 收到关闭信号，退出");
}

// =============================================================================
// 主示例函数
// =============================================================================

/// 示例 2a：基本生产者-消费者模式
fn example_basic_producer_consumer() {
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║  示例 2a：基本生产者-消费者模式                     ║");
    println!("╚══════════════════════════════════════════════════════╝");

    let start = Instant::now();
    let (runtime, spawner) = MiniTokio::new();

    // 创建共享队列
    let queue = Arc::new(BoundedQueue::new(5)); // 容量为5的有界队列
    let shutdown_signal = Arc::new(AtomicBool::new(false));
    let processed_count = Arc::new(AtomicUsize::new(0));

    // 启动生产者
    let producers = vec![
        (1, 8, 50), // (id, 生产数量, 生产延迟ms)
        (2, 6, 80),
        (3, 10, 30),
    ];

    for (id, count, delay) in producers {
        let queue = Arc::clone(&queue);
        spawner.spawn(async move {
            producer_task(id, queue, count, delay).await;
        });
    }

    // 启动消费者
    let consumers = vec![1, 2]; // 两个消费者

    for id in consumers {
        let queue = Arc::clone(&queue);
        let shutdown = Arc::clone(&shutdown_signal);
        let processed = Arc::clone(&processed_count);
        spawner.spawn(async move {
            consumer_task(id, queue, processed, shutdown).await;
        });
    }

    // 启动监控器
    let queue_monitor = Arc::clone(&queue);
    let shutdown_monitor = Arc::clone(&shutdown_signal);
    spawner.spawn(async move {
        monitor_task(queue_monitor, shutdown_monitor, 200).await;
    });

    // 添加一个协调任务：等待所有生产者完成，然后关闭队列
    let spawner_coord = spawner.clone();
    let queue_coord = Arc::clone(&queue);
    let shutdown_coord = Arc::clone(&shutdown_signal);

    spawner_coord.spawn(async move {
        // 等待足够时间让生产者完成（实际中应该用更精确的同步）
        Delay::new(Duration::from_millis(1500)).await;

        println!("\n  [协调器] 所有生产者应已完成，关闭队列...");
        queue_coord.shutdown();
        shutdown_coord.store(true, Ordering::SeqCst);

        // 给消费者一些时间处理剩余项
        Delay::new(Duration::from_millis(500)).await;

        let (queue_len, produced, consumed) = queue_coord.stats();
        println!("  [协调器] 最终统计:");
        println!("    • 队列剩余: {} 项", queue_len);
        println!("    • 总生产: {} 项", produced);
        println!("    • 总消费: {} 项", consumed);
        println!(
            "    • 处理率: {:.1}%",
            (consumed as f32 / produced as f32) * 100.0
        );
    });

    drop(spawner);
    runtime.run();

    let elapsed = start.elapsed();
    println!("\n系统运行完成:");
    println!("  • 总运行时间: {:.2?}", elapsed);
    println!("  • 总处理项数: {}", processed_count.load(Ordering::SeqCst));
    println!(
        "  • 平均吞吐量: {:.1} 项/秒",
        processed_count.load(Ordering::SeqCst) as f64 / elapsed.as_secs_f64()
    );
}

/// 示例 2b：使用 block_on 的简化版本
fn example_simplified_with_block_on() {
    println!("\n╔══════════════════════════════════════════════════════╗");
    println!("║  示例 2b：使用 block_on 的简化版本                  ║");
    println!("╚══════════════════════════════════════════════════════╝");

    block_on(async {
        println!("模拟简单的任务队列处理...");

        // 创建队列
        let queue = Arc::new(BoundedQueue::new(3));
        let processed = Arc::new(AtomicUsize::new(0));

        // 启动一个生产者和一个消费者
        let producer = async {
            for i in 0..5 {
                Delay::new(Duration::from_millis(60)).await;
                let item = format!("任务-{}", i + 1);

                // 简单重试逻辑
                for retry in 0.. {
                    match queue.push(item.clone()) {
                        Ok(()) => {
                            println!("    [生产] {}", item);
                            break;
                        }
                        Err(_) => {
                            if retry >= 2 {
                                println!("    [生产] 队列满，放弃: {}", item);
                                break;
                            }
                            yield_now().await;
                        }
                    }
                }
            }
            println!("    [生产] 完成");
        };

        let consumer = async {
            let mut count = 0;
            while count < 5 {
                if let Some(item) = queue.pop() {
                    Delay::new(Duration::from_millis(40)).await;
                    println!("    [消费] 处理: {}", item);
                    processed.fetch_add(1, Ordering::SeqCst);
                    count += 1;
                } else {
                    Delay::new(Duration::from_millis(10)).await;
                }
            }
            println!("    [消费] 完成");
        };

        // 并发运行生产者和消费者
        join(producer, consumer).await;

        println!("\n处理完成:");
        println!("  • 成功处理: {} 个任务", processed.load(Ordering::SeqCst));
    });
}

/// 示例 2c：工作窃取模式（Work Stealing）模拟
fn example_work_stealing_simulation() {
    println!("\n╔══════════════════════════════════════════════════════╗");
    println!("║  示例 2c：工作窃取模式模拟                         ║");
    println!("╚══════════════════════════════════════════════════════╝");

    let (runtime, spawner) = MiniTokio::new();
    let start = Instant::now();

    // 创建多个工作队列（模拟多线程工作窃取）
    let queues: Vec<Arc<BoundedQueue<String>>> =
        (0..3).map(|_| Arc::new(BoundedQueue::new(4))).collect();

    let total_tasks = Arc::new(AtomicUsize::new(0));
    let completed_tasks = Arc::new(AtomicUsize::new(0));

    // 创建任务生成器（向随机队列分发任务）
    for gen_id in 0..2 {
        let queues = queues.clone();
        let total = Arc::clone(&total_tasks);

        spawner.spawn(async move {
            for i in 0..6 {
                Delay::new(Duration::from_millis(70)).await;

                // 随机选择一个队列
                let queue_idx = (gen_id * 3 + i) % queues.len();
                let task = format!("任务-G{}-T{}", gen_id + 1, i + 1);

                if queues[queue_idx].push(task.clone()).is_ok() {
                    println!("  [生成器{}] 分发到队列{}: {}", gen_id + 1, queue_idx, task);
                    total.fetch_add(1, Ordering::SeqCst);
                } else {
                    println!(
                        "  [生成器{}] 队列{}满，任务丢弃: {}",
                        gen_id + 1,
                        queue_idx,
                        task
                    );
                }

                yield_now().await;
            }
            println!("  [生成器{}] 完成", gen_id + 1);
        });
    }

    // 创建工作线程（每个线程有自己的队列，但可以窃取其他队列的任务）
    for worker_id in 0..3 {
        let queues = queues.clone();
        let completed = Arc::clone(&completed_tasks);
        let my_queue_idx = worker_id;

        spawner.spawn(async move {
            println!(
                "  [工作线程{}] 启动 (主队列: {})",
                worker_id + 1,
                my_queue_idx
            );
            let mut processed = 0;
            let mut steal_attempts = 0;
            let mut successful_steals = 0;

            loop {
                // 1. 先尝试自己的队列
                if let Some(task) = queues[my_queue_idx].pop() {
                    Delay::new(Duration::from_millis(50)).await;
                    println!("  [工作线程{}] 处理本地任务: {}", worker_id + 1, task);
                    processed += 1;
                    completed.fetch_add(1, Ordering::SeqCst);
                    continue;
                }

                // 2. 自己的队列空，尝试窃取其他队列
                steal_attempts += 1;
                let mut stole = false;

                for offset in 1..queues.len() {
                    let target_idx = (my_queue_idx + offset) % queues.len();
                    if let Some(task) = queues[target_idx].pop() {
                        Delay::new(Duration::from_millis(60)).await; // 窃取有额外开销
                        println!(
                            "  [工作线程{}] 🎯 窃取队列{}的任务: {}",
                            worker_id + 1,
                            target_idx,
                            task
                        );
                        processed += 1;
                        completed.fetch_add(1, Ordering::SeqCst);
                        successful_steals += 1;
                        stole = true;
                        break;
                    }
                }

                if !stole {
                    // 所有队列都空，短暂等待
                    if steal_attempts > 10 {
                        // 长时间无工作，可能可以退出了
                        break;
                    }
                    Delay::new(Duration::from_millis(20)).await;
                }

                yield_now().await;
            }

            println!(
                "  [工作线程{}] 退出，处理: {} 任务 (窃取: {}/{} 次成功)",
                worker_id + 1,
                processed,
                successful_steals,
                steal_attempts
            );
        });
    }

    // 添加监控任务
    let total_tasks_monitor = Arc::clone(&total_tasks);
    let completed_tasks_monitor = Arc::clone(&completed_tasks);

    spawner.spawn(async move {
        let mut last_completed = 0;
        while completed_tasks_monitor.load(Ordering::SeqCst)
            < total_tasks_monitor.load(Ordering::SeqCst)
        {
            Delay::new(Duration::from_millis(300)).await;

            let current = completed_tasks_monitor.load(Ordering::SeqCst);
            let total = total_tasks_monitor.load(Ordering::SeqCst);
            if current > last_completed {
                let progress = (current as f32 / total as f32) * 100.0;
                println!("  [监控] 进度: {}/{} ({:.1}%)", current, total, progress);
                last_completed = current;
            }
        }

        println!("  [监控] 所有任务完成!");
    });

    // 等待足够时间让所有任务完成
    spawner.spawn(async move {
        Delay::new(Duration::from_millis(3000)).await;
        println!("  [系统] 运行时间结束");
    });

    drop(spawner);
    runtime.run();

    let elapsed = start.elapsed();
    println!("\n工作窃取模拟完成:");
    println!("  • 总运行时间: {:.2?}", elapsed);
    println!("  • 总生成任务: {}", total_tasks.load(Ordering::SeqCst));
    println!("  • 总完成任务: {}", completed_tasks.load(Ordering::SeqCst));
    println!(
        "  • 吞吐量: {:.1} 任务/秒",
        completed_tasks.load(Ordering::SeqCst) as f64 / elapsed.as_secs_f64()
    );
}

fn main() {
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║          生产者-消费者模式示例                       ║");
    println!("║          展示 Mini-Tokio 的任务协调能力              ║");
    println!("╚══════════════════════════════════════════════════════╝");

    example_basic_producer_consumer();
    example_simplified_with_block_on();
    example_work_stealing_simulation();

    println!("\n╔══════════════════════════════════════════════════════╗");
    println!("║          示例完成！                                  ║");
    println!("╚══════════════════════════════════════════════════════╝");
}
