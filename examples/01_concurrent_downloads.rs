//! 示例 1：并发下载模拟
//!
//! 模拟从多个 URL 并发下载文件，展示：
//! 1. 并发执行多个 I/O 密集型任务
//! 2. 使用 join 等待所有任务完成
//! 3. 处理不同延迟的模拟网络请求
//! 4. 收集并汇总结果

use mini_tokio::combinators::join;
use mini_tokio::executor::{block_on, MiniTokio};
use mini_tokio::timer::Delay;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 模拟下载一个 URL 的内容
async fn download_url(url: &str, simulated_latency_ms: u64) -> String {
    println!("  [下载开始] {}", url);

    // 模拟网络延迟（实际中可能是 TCP 连接、DNS 解析等）
    Delay::new(Duration::from_millis(simulated_latency_ms)).await;

    // 模拟下载数据（实际中可能是读取 socket）
    let data_size = simulated_latency_ms as usize * 100; // 模拟数据大小与延迟相关
    let data = format!("来自 {} 的数据 ({} bytes)", url, data_size);

    println!("  [下载完成] {} (耗时 {}ms)", url, simulated_latency_ms);
    data
}

/// 示例 1a：使用 block_on 并发下载多个 URL
fn example_block_on_concurrent() {
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║  示例 1a：使用 block_on 并发下载                     ║");
    println!("╚══════════════════════════════════════════════════════╝");

    let start = Instant::now();

    // 定义要下载的 URL 和模拟延迟
    let urls = vec![
        ("https://api.example.com/data1", 80),
        ("https://api.example.com/data2", 120),
        ("https://api.example.com/data3", 40),
        ("https://api.example.com/data4", 200),
        ("https://api.example.com/data5", 60),
    ];

    // 使用 join 并发下载所有 URL
    let results = block_on(async {
        // 简化版本：直接顺序 await，但通过 join 实现并发
        // 对于 5 个 URL，我们分成两组并发执行
        if urls.len() >= 2 {
            // 前两个并发
            let (r1, r2) = join(async { download_url(urls[0].0, urls[0].1).await }, async {
                download_url(urls[1].0, urls[1].1).await
            })
            .await;

            let mut results = vec![r1, r2];

            // 剩余的顺序执行（简化处理）
            for &(url, latency) in &urls[2..] {
                results.push(download_url(url, latency).await);
            }
            results
        } else if urls.len() == 1 {
            vec![download_url(urls[0].0, urls[0].1).await]
        } else {
            vec![]
        }
    });

    let elapsed = start.elapsed();

    println!("\n下载结果汇总：");
    for (i, result) in results.iter().enumerate() {
        println!("  {}. {}", i + 1, result);
    }

    println!("\n统计信息：");
    println!("  • 总耗时: {:.2?}", elapsed);
    println!("  • 下载数量: {}", results.len());
    println!(
        "  • 平均延迟: {:.1}ms",
        urls.iter().map(|&(_, l)| l).sum::<u64>() as f64 / urls.len() as f64
    );
    println!(
        "  • 并发效率: {:.1}%",
        (urls.iter().map(|&(_, l)| l).max().unwrap() as f64 / elapsed.as_millis() as f64) * 100.0
    );
}

/// 示例 1b：使用 MiniTokio 运行时并发下载（更接近实际应用）
fn example_runtime_concurrent() {
    println!("\n╔══════════════════════════════════════════════════════╗");
    println!("║  示例 1b：使用 MiniTokio 运行时并发下载              ║");
    println!("╚══════════════════════════════════════════════════════╝");

    let start = Instant::now();
    let (runtime, spawner) = MiniTokio::new();
    let completed_count = Arc::new(AtomicUsize::new(0));
    let total_bytes = Arc::new(AtomicUsize::new(0));

    // 模拟的 API 端点
    let endpoints = vec![
        ("用户数据".to_string(), 50, 1500), // (名称, 延迟ms, 数据大小)
        ("产品目录".to_string(), 120, 5000),
        ("订单历史".to_string(), 80, 3000),
        ("库存状态".to_string(), 30, 800),
        ("推荐列表".to_string(), 200, 2500),
        ("购物车".to_string(), 40, 1200),
        ("支付状态".to_string(), 160, 1800),
    ];
    let endpoints_count = endpoints.len();
    let endpoints_clone = endpoints.clone(); // 克隆一份用于监控任务

    for (endpoint_name, latency_ms, data_size) in endpoints {
        let spawner = spawner.clone();
        let completed = Arc::clone(&completed_count);
        let total = Arc::clone(&total_bytes);

        spawner.spawn(async move {
            println!("  [请求开始] {} (预计 {}ms)", endpoint_name, latency_ms);

            // 模拟网络请求延迟
            Delay::new(Duration::from_millis(latency_ms)).await;

            // 模拟数据处理
            Delay::new(Duration::from_millis(10)).await; // 解析响应

            completed.fetch_add(1, Ordering::SeqCst);
            total.fetch_add(data_size, Ordering::SeqCst);

            println!("  [请求完成] {} ✓ ({} bytes)", endpoint_name, data_size);
        });
    }

    // 添加一个监控任务，定期报告进度
    let spawner_monitor = spawner.clone();
    let completed_monitor = Arc::clone(&completed_count);
    let _total_monitor = Arc::clone(&total_bytes);
    let start_monitor = start;

    spawner_monitor.spawn(async move {
        let mut last_report = 0;
        while completed_monitor.load(Ordering::SeqCst) < endpoints_count {
            Delay::new(Duration::from_millis(50)).await;

            let current = completed_monitor.load(Ordering::SeqCst);
            if current > last_report {
                let elapsed = start_monitor.elapsed();
                let progress = (current as f32 / endpoints_count as f32) * 100.0;
                println!(
                    "  [进度] {}/{} 完成 ({:.1}%) - 耗时: {:.2?}",
                    current, endpoints_count, progress, elapsed
                );
                last_report = current;
            }
        }
    });

    // 添加一个汇总任务
    let spawner_summary = spawner.clone();
    let completed_summary = Arc::clone(&completed_count);
    let total_summary = Arc::clone(&total_bytes);
    let endpoints_count_clone = endpoints_count;

    spawner_summary.spawn(async move {
        // 等待所有下载完成
        while completed_summary.load(Ordering::SeqCst) < endpoints_count_clone {
            Delay::new(Duration::from_millis(10)).await;
        }

        let total_bytes = total_summary.load(Ordering::SeqCst);
        println!("\n  [汇总] 所有 {} 个端点请求完成！", endpoints_count);
        println!("  [汇总] 总数据量: {} bytes", total_bytes);
        println!(
            "  [汇总] 平均每个响应: {} bytes",
            total_bytes / endpoints_count
        );
    });

    drop(spawner);
    runtime.run();

    let elapsed = start.elapsed();
    println!("\n最终统计：");
    println!("  • 总端点数: {}", endpoints_count);
    println!("  • 总耗时: {:.2?}", elapsed);
    println!("  • 总数据量: {} bytes", total_bytes.load(Ordering::SeqCst));
    println!(
        "  • 吞吐量: {:.1} bytes/ms",
        total_bytes.load(Ordering::SeqCst) as f64 / elapsed.as_millis() as f64
    );

    // 计算并发效率：最慢端点的延迟 vs 实际总时间
    let max_latency = endpoints_clone.iter().map(|(_, l, _)| *l).max().unwrap();
    let efficiency = (max_latency as f64 / elapsed.as_millis() as f64) * 100.0;
    println!("  • 并发效率: {:.1}% (理想: 100%)", efficiency);
}

/// 示例 1c：带超时和错误处理的下载
fn example_with_timeout_and_errors() {
    println!("\n╔══════════════════════════════════════════════════════╗");
    println!("║  示例 1c：带超时和错误处理的下载                     ║");
    println!("╚══════════════════════════════════════════════════════╝");

    use mini_tokio::combinators::{select, timeout, Either};

    block_on(async {
        println!("模拟不可靠网络环境下的下载...");

        // 模拟一个可能超时的慢速下载
        let slow_download = async {
            println!("  [慢速下载] 开始 (可能需要 300ms)");
            Delay::new(Duration::from_millis(300)).await;
            println!("  [慢速下载] 完成");
            Ok::<_, &str>("完整数据")
        };

        // 设置 150ms 超时
        match timeout(slow_download, Duration::from_millis(150)).await {
            Ok(Ok(data)) => println!("  [结果] 成功: {}", data),
            Ok(Err(e)) => println!("  [结果] 下载错误: {}", e),
            Err(_) => println!("  [结果] 超时！使用备用方案"),
        }

        // 示例：多个备用源，取最先响应的
        println!("\n尝试多个镜像源下载...");

        let mirror_a = async {
            Delay::new(Duration::from_millis(180)).await;
            Either::<&str, &str>::Left("镜像A的数据")
        };

        let mirror_b = async {
            Delay::new(Duration::from_millis(90)).await;
            Either::<&str, &str>::Right("镜像B的数据")
        };

        match select(mirror_a, mirror_b).await {
            Either::Left(data) => println!("  [镜像] 使用镜像A: {:?}", data),
            Either::Right(data) => println!("  [镜像] 使用镜像B (更快): {:?}", data),
        }
    });
}

fn main() {
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║          并发下载模拟示例                           ║");
    println!("║          展示 Mini-Tokio 的 I/O 并发能力             ║");
    println!("╚══════════════════════════════════════════════════════╝");

    example_block_on_concurrent();
    example_runtime_concurrent();
    example_with_timeout_and_errors();

    println!("\n╔══════════════════════════════════════════════════════╗");
    println!("║          示例完成！                                  ║");
    println!("╚══════════════════════════════════════════════════════╝");
}
