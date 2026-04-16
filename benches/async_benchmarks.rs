//! 异步运行时基准测试：对比 Mini-Tokio 与生产级 Tokio
//!
//! 本基准测试从多个维度对比 mini-tokio 与 tokio 的性能：
//! 1. 任务调度开销
//! 2. 组合子性能（join/select/timeout）
//! 3. 并发任务吞吐量
//! 4. 延迟模拟的 I/O 性能
//!
//! 为了公平比较，tokio 运行时配置为单线程模式（与 mini-tokio 一致）。
//!
//! 注意：此基准测试需要启用 "benchmarks" 特性：
//!   cargo bench --features benchmarks

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use mini_tokio::{combinators, executor};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

// ============================================================================
// 基础工具函数
// ============================================================================

/// 创建固定时间的延迟 Future（模拟 I/O 等待）
fn sleep(duration: Duration) -> mini_tokio::timer::Delay {
    mini_tokio::timer::Delay::new(duration)
}

/// 计算密集型任务，用于测试 CPU 密集型负载
async fn cpu_intensive_task(iterations: u32) -> u32 {
    let mut result = 0u32;
    for i in 0..iterations {
        result = result.wrapping_add(i);
        result = result.rotate_left(3);
    }
    result
}

/// 模拟 I/O 密集型任务（延迟 + 少量计算）
async fn io_simulation_task(iterations: u32, delay: Duration) -> u32 {
    sleep(delay).await;
    cpu_intensive_task(iterations).await
}

// ============================================================================
// 基准测试 1: 任务调度开销
// ============================================================================

/// 测量创建和运行一个简单任务的开销
fn bench_task_spawn_overhead(c: &mut Criterion) {
    let mut group = c.benchmark_group("task_spawn_overhead");

    // Mini-Tokio 基准测试
    group.bench_function("mini_tokio", |b| {
        b.iter(|| {
            // 使用 block_on 运行一个简单任务
            executor::block_on(async {
                black_box(());
            });
        });
    });

    // Tokio 基准测试（单线程运行时）
    #[cfg(feature = "benchmarks")]
    {
        use tokio::runtime::Builder;
        
        group.bench_function("tokio_single_thread", |b| {
            let rt = Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            b.iter(|| {
                rt.block_on(async {
                    black_box(());
                });
            });
        });

        // Tokio 基准测试（多线程运行时，用于对比）
        group.bench_function("tokio_multi_thread", |b| {
            let rt = Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();

            b.iter(|| {
                rt.block_on(async {
                    black_box(());
                });
            });
        });
    }

    group.finish();
}

/// 测量生成多个任务的开销
fn bench_batch_task_spawn(c: &mut Criterion) {
    let task_counts = [1, 10, 100, 1000];
    let mut group = c.benchmark_group("batch_task_spawn");

    for &count in &task_counts {
        // Mini-Tokio 基准测试
        group.bench_with_input(
            BenchmarkId::new("mini_tokio", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let (executor, spawner) = executor::MiniTokio::new();

                    // 生成多个任务
                    for _ in 0..count {
                        spawner.spawn(async {
                            black_box(());
                        });
                    }

                    // 运行所有任务
                    executor.run();
                });
            },
        );

        // Tokio 单线程基准测试
        #[cfg(feature = "benchmarks")]
        {
            use tokio::runtime::Builder;
            
            group.bench_with_input(
                BenchmarkId::new("tokio_single_thread", count),
                &count,
                |b, &count| {
                    let rt = Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();

                    b.iter(|| {
                        rt.block_on(async {
                            for _ in 0..count {
                                tokio::spawn(async {
                                    black_box(());
                                });
                            }
                        });
                    });
                },
            );
        }
    }

    group.finish();
}

// ============================================================================
// 基准测试 2: 组合子性能
// ============================================================================

/// 测量 join 组合子性能
fn bench_join_combinator(c: &mut Criterion) {
    let mut group = c.benchmark_group("join_combinator");

    // 测试不同数量的 Future 进行 join
    let future_counts = [2, 4, 8, 16];

    for &count in &future_counts {
        // Mini-Tokio 基准测试
        group.bench_with_input(
            BenchmarkId::new("mini_tokio", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    // 使用 MiniTokio 执行器而不是 block_on，以便并发执行任务
                    let (executor, spawner) = executor::MiniTokio::new();

                    // 生成多个任务
                    for i in 0..count {
                        spawner.spawn(async move {
                            cpu_intensive_task(100).await;
                            black_box(i);
                        });
                    }

                    // 运行所有任务
                    executor.run();
                });
            },
        );

        // Tokio 基准测试
        #[cfg(feature = "benchmarks")]
        {
            use tokio::runtime::Builder;
            
            group.bench_with_input(BenchmarkId::new("tokio", count), &count, |b, &count| {
                let rt = Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();

                b.iter(|| {
                    rt.block_on(async {
                        let mut handles = Vec::new();
                        for i in 0..count {
                            let handle = tokio::spawn(async move {
                                // 模拟 CPU 密集型任务
                                cpu_intensive_task(100).await;
                                black_box(i);
                            });
                            handles.push(handle);
                        }

                        // 等待所有任务完成
                        for handle in handles {
                            handle.await.unwrap();
                        }
                    });
                });
            });
        }
    }

    group.finish();
}

/// 测量 select 组合子性能
fn bench_select_combinator(c: &mut Criterion) {
    let mut group = c.benchmark_group("select_combinator");

    // Mini-Tokio 基准测试
    group.bench_function("mini_tokio", |b| {
        b.iter(|| {
            executor::block_on(async {
                let future1 = async {
                    cpu_intensive_task(50).await;
                    1
                };
                let future2 = async {
                    cpu_intensive_task(75).await;
                    2
                };

                let result = combinators::select(future1, future2).await;
                black_box(result);
            });
        });
    });

    // Tokio 基准测试
    #[cfg(feature = "benchmarks")]
    {
        use tokio::runtime::Builder;
        
        group.bench_function("tokio", |b| {
            let rt = Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            b.iter(|| {
                rt.block_on(async {
                    tokio::select! {
                        result1 = async {
                            cpu_intensive_task(50).await;
                            1
                        } => black_box(result1),
                        result2 = async {
                            cpu_intensive_task(75).await;
                            2
                        } => black_box(result2),
                    }
                });
            });
        });
    }

    group.finish();
}

/// 测量 timeout 组合子性能
fn bench_timeout_combinator(c: &mut Criterion) {
    let mut group = c.benchmark_group("timeout_combinator");

    // 测试不同超时时间的场景
    let timeout_durations = [
        Duration::from_micros(1),
        Duration::from_micros(10),
        Duration::from_millis(1),
    ];

    for (i, &duration) in timeout_durations.iter().enumerate() {
        // Mini-Tokio 基准测试
        group.bench_with_input(
            BenchmarkId::new("mini_tokio", format!("timeout_{}", i)),
            &duration,
            |b, &duration| {
                b.iter(|| {
                    executor::block_on(async {
                        // 创建一个立即完成的 Future
                        let future = async { 42 };

                        // 应用超时
                        let result = combinators::timeout(future, duration).await;
                        let _ = black_box(result);
                    });
                });
            },
        );

        // Tokio 基准测试
        #[cfg(feature = "benchmarks")]
        {
            use tokio::runtime::Builder;
            
            group.bench_with_input(
                BenchmarkId::new("tokio", format!("timeout_{}", i)),
                &duration,
                |b, &duration| {
                    let rt = Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();

                    b.iter(|| {
                        rt.block_on(async {
                            let result = tokio::time::timeout(duration, async { 42 }).await;
                            let _ = black_box(result);
                        });
                    });
                },
            );
        }
    }

    group.finish();
}

// ============================================================================
// 基准测试 3: 并发任务吞吐量
// ============================================================================

/// 测量并发执行多个任务的吞吐量
fn bench_concurrent_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("concurrent_throughput");

    // 不同并发级别
    let concurrency_levels = [10, 50, 100, 200];

    for &concurrency in &concurrency_levels {
        // Mini-Tokio 基准测试
        group.bench_with_input(
            BenchmarkId::new("mini_tokio", concurrency),
            &concurrency,
            |b, &concurrency| {
                b.iter(|| {
                    let (executor, spawner) = executor::MiniTokio::new();

                    // 创建并发任务
                    for i in 0..concurrency {
                        spawner.spawn(async move {
                            // 混合 CPU 和 I/O 模拟
                            if i % 3 == 0 {
                                cpu_intensive_task(100).await;
                            } else {
                                io_simulation_task(50, Duration::from_millis(1)).await;
                            }
                            black_box(i);
                        });
                    }

                    // 运行所有任务
                    executor.run();
                });
            },
        );

        // Tokio 单线程基准测试
        #[cfg(feature = "benchmarks")]
        {
            use tokio::runtime::Builder;
            
            group.bench_with_input(
                BenchmarkId::new("tokio_single_thread", concurrency),
                &concurrency,
                |b, &concurrency| {
                    let rt = Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();

                    b.iter(|| {
                        rt.block_on(async {
                            let mut handles = Vec::new();

                            for i in 0..concurrency {
                                let handle = tokio::spawn(async move {
                                    // 混合 CPU 和 I/O 模拟
                                    if i % 3 == 0 {
                                        cpu_intensive_task(100).await;
                                    } else {
                                        io_simulation_task(50, Duration::from_millis(1)).await;
                                    }
                                    black_box(i);
                                });
                                handles.push(handle);
                            }

                            // 等待所有任务完成
                            for handle in handles {
                                handle.await.unwrap();
                            }
                        });
                    });
                },
            );
        }
    }

    group.finish();
}

// ============================================================================
// 基准测试 4: 延迟模拟性能
// ============================================================================

/// 测量带有延迟的任务调度性能（模拟 I/O 操作）
fn bench_delayed_tasks(c: &mut Criterion) {
    let mut group = c.benchmark_group("delayed_tasks");

    // 不同延迟时间的场景
    let delay_scenarios = [
        ("no_delay", 0),
        ("micro_delay", 100),  // 100微秒
        ("milli_delay", 1000), // 1毫秒
    ];

    for (name, delay_micros) in &delay_scenarios {
        let delay_duration = Duration::from_micros(*delay_micros as u64);

        // Mini-Tokio 基准测试
        group.bench_with_input(
            BenchmarkId::new("mini_tokio", *name),
            &delay_duration,
            |b, &delay_duration| {
                b.iter(|| {
                    let (executor, spawner) = executor::MiniTokio::new();

                    // 创建多个带有延迟的任务
                    for i in 0..10 {
                        let delay = delay_duration;
                        spawner.spawn(async move {
                            if delay > Duration::ZERO {
                                sleep(delay).await;
                            }
                            cpu_intensive_task(50).await;
                            black_box(i);
                        });
                    }

                    // 运行所有任务
                    executor.run();
                });
            },
        );

        // Tokio 基准测试
        #[cfg(feature = "benchmarks")]
        {
            use tokio::runtime::Builder;
            
            group.bench_with_input(
                BenchmarkId::new("tokio", *name),
                &delay_duration,
                |b, &delay_duration| {
                    let rt = Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();

                    b.iter(|| {
                        rt.block_on(async {
                            let mut handles = Vec::new();
                            for i in 0..10 {
                                let delay = delay_duration;
                                let handle = tokio::spawn(async move {
                                    if delay > Duration::ZERO {
                                        tokio::time::sleep(delay).await;
                                    }
                                    cpu_intensive_task(50).await;
                                    black_box(i);
                                });
                                handles.push(handle);
                            }

                            // 等待所有任务完成
                            for handle in handles {
                                handle.await.unwrap();
                            }
                        });
                    });
                },
            );
        }
    }

    group.finish();
}

// ============================================================================
// 基准测试 5: 内存使用和分配性能
// ============================================================================

/// 一个简单的 Future，用于测试内存分配开销
struct SimpleFuture {
    value: u32,
    completed: bool,
}

impl SimpleFuture {
    fn new(value: u32) -> Self {
        Self {
            value,
            completed: false,
        }
    }
}

impl Future for SimpleFuture {
    type Output = u32;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.completed {
            panic!("poll called after completion");
        }

        self.completed = true;
        Poll::Ready(self.value)
    }
}

/// 测量 Future 分配和轮询开销
fn bench_future_allocation(c: &mut Criterion) {
    let mut group = c.benchmark_group("future_allocation");

    // 不同 Future 数量的场景
    let allocation_counts = [1, 10, 100];

    for &count in &allocation_counts {
        // Mini-Tokio 基准测试
        group.bench_with_input(
            BenchmarkId::new("mini_tokio", count),
            &count,
            |b, &count| {
                b.iter(|| {
                    let (executor, spawner) = executor::MiniTokio::new();

                    for i in 0..count {
                        spawner.spawn(async move {
                            // 使用自定义的简单 Future，避免额外分配
                            let value = SimpleFuture::new(i as u32).await;
                            black_box(value);
                        });
                    }

                    executor.run();
                });
            },
        );

        // Tokio 基准测试
        #[cfg(feature = "benchmarks")]
        {
            use tokio::runtime::Builder;
            
            group.bench_with_input(BenchmarkId::new("tokio", count), &count, |b, &count| {
                let rt = Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();

                b.iter(|| {
                    rt.block_on(async {
                        let mut handles = Vec::new();

                        for i in 0..count {
                            let handle = tokio::spawn(async move {
                                let value = SimpleFuture::new(i as u32).await;
                                black_box(value);
                            });
                            handles.push(handle);
                        }

                        for handle in handles {
                            handle.await.unwrap();
                        }
                    });
                });
            });
        }
    }

    group.finish();
}

// ============================================================================
// 主函数：注册所有基准测试
// ============================================================================

criterion_group!(
    name = benches;
    config = Criterion::default()
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3))
        .sample_size(100)
        .nresamples(10_000);
    targets =
        bench_task_spawn_overhead,
        bench_batch_task_spawn,
        bench_join_combinator,
        bench_select_combinator,
        bench_timeout_combinator,
        bench_concurrent_throughput,
        bench_delayed_tasks,
        bench_future_allocation
);

criterion_main!(benches);