//! 示例 3：简化的 Web 服务器模拟
//!
//! 展示 Mini-Tokio 处理并发 HTTP 请求的能力
//! 包含：
//! 1. 并发处理多个客户端请求
//! 2. 简单的路由系统
//! 3. 请求统计和监控

use mini_tokio::executor::MiniTokio;
use mini_tokio::timer::Delay;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

// =============================================================================
// 简单的 HTTP 请求/响应类型
// =============================================================================

#[derive(Debug, Clone)]
struct HttpRequest {
    #[allow(dead_code)]
    client_id: usize,
    path: String,
    #[allow(dead_code)]
    method: String,
}

#[derive(Debug, Clone)]
struct HttpResponse {
    status_code: u16,
    #[allow(dead_code)]
    body: String,
    #[allow(dead_code)]
    processing_time_ms: u64,
}

impl HttpResponse {
    fn ok(body: impl Into<String>) -> Self {
        HttpResponse {
            status_code: 200,
            body: body.into(),
            processing_time_ms: 0,
        }
    }

    fn not_found() -> Self {
        HttpResponse {
            status_code: 404,
            body: "404 - Not Found".to_string(),
            processing_time_ms: 0,
        }
    }
}

// =============================================================================
// 请求处理器
// =============================================================================

/// 处理健康检查请求
async fn handle_health_check(_req: HttpRequest) -> HttpResponse {
    Delay::new(Duration::from_millis(5)).await;
    HttpResponse::ok("OK - Server is healthy")
}

/// 处理用户数据请求
async fn handle_users(_req: HttpRequest) -> HttpResponse {
    // 模拟数据库查询
    Delay::new(Duration::from_millis(80)).await;
    HttpResponse::ok("用户数据: [Alice, Bob, Charlie]")
}

/// 处理产品数据请求
async fn handle_products(_req: HttpRequest) -> HttpResponse {
    // 模拟更长的数据库查询
    Delay::new(Duration::from_millis(120)).await;
    HttpResponse::ok("产品数据: [Laptop, Phone, Tablet]")
}

/// 处理计算密集型请求
async fn handle_compute(_req: HttpRequest) -> HttpResponse {
    // 模拟 CPU 密集型计算
    for i in 0..5 {
        Delay::new(Duration::from_millis(30)).await;
        if i % 2 == 0 {
            // 定期让出执行权
            mini_tokio::combinators::yield_now().await;
        }
    }
    HttpResponse::ok("计算结果: 42")
}

/// 根据路径路由请求
async fn handle_request(req: HttpRequest) -> HttpResponse {
    match req.path.as_str() {
        "/health" => handle_health_check(req).await,
        "/api/users" => handle_users(req).await,
        "/api/products" => handle_products(req).await,
        "/api/compute" => handle_compute(req).await,
        _ => HttpResponse::not_found(),
    }
}

// =============================================================================
// 服务器统计
// =============================================================================

struct ServerStats {
    total_requests: AtomicU64,
    successful_requests: AtomicU64,
    total_processing_time_ms: AtomicU64,
}

impl ServerStats {
    fn new() -> Self {
        ServerStats {
            total_requests: AtomicU64::new(0),
            successful_requests: AtomicU64::new(0),
            total_processing_time_ms: AtomicU64::new(0),
        }
    }

    fn record_request(&self, success: bool, processing_time_ms: u64) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);
        if success {
            self.successful_requests.fetch_add(1, Ordering::Relaxed);
        }
        self.total_processing_time_ms
            .fetch_add(processing_time_ms, Ordering::Relaxed);
    }

    fn get_stats(&self) -> (u64, u64, u64) {
        (
            self.total_requests.load(Ordering::Relaxed),
            self.successful_requests.load(Ordering::Relaxed),
            self.total_processing_time_ms.load(Ordering::Relaxed),
        )
    }
}

// =============================================================================
// 客户端连接处理
// =============================================================================

/// 处理单个客户端连接
async fn handle_client_connection(client_id: usize, stats: Arc<ServerStats>) {
    println!("  [连接] 客户端 {} 已连接", client_id);

    // 模拟客户端发送多个请求
    let request_count = (client_id % 3) + 2; // 每个客户端发送2-4个请求

    for request_num in 1..=request_count {
        // 模拟请求间隔
        Delay::new(Duration::from_millis(30)).await;

        // 创建模拟请求
        let paths = [
            "/health",
            "/api/users",
            "/api/products",
            "/api/compute",
            "/unknown",
        ];
        let path_idx = (client_id + request_num) % paths.len();

        let req = HttpRequest {
            client_id,
            path: paths[path_idx].to_string(),
            method: "GET".to_string(),
        };

        // 记录请求开始时间
        let start_time = Instant::now();

        // 处理请求
        let response = handle_request(req.clone()).await;

        let processing_time = start_time.elapsed().as_millis() as u64;

        // 记录统计
        let success = response.status_code < 400;
        stats.record_request(success, processing_time);

        println!(
            "  [请求] 客户端 {} 请求 {}: {} -> {} ({}ms)",
            client_id, request_num, req.path, response.status_code, processing_time
        );

        // 模拟响应发送延迟
        Delay::new(Duration::from_millis(10)).await;
    }

    // 模拟连接保持时间
    Delay::new(Duration::from_millis(50)).await;

    println!("  [连接] 客户端 {} 断开连接", client_id);
}

// =============================================================================
// 监控任务
// =============================================================================

/// 监控服务器状态
async fn monitor_task(stats: Arc<ServerStats>, duration_secs: u64) {
    println!("  [监控] 服务器监控启动，运行 {} 秒", duration_secs);

    let start_time = Instant::now();
    let mut last_report = Instant::now();
    let mut last_stats = (0, 0, 0);

    while start_time.elapsed() < Duration::from_secs(duration_secs) {
        Delay::new(Duration::from_millis(1000)).await; // 每秒报告一次

        let current_stats = stats.get_stats();

        // 只在统计信息变化或每5秒报告一次
        if current_stats != last_stats || last_report.elapsed() > Duration::from_secs(5) {
            let (total, success, total_time) = current_stats;

            let avg_time = if total > 0 { total_time / total } else { 0 };

            let success_rate = if total > 0 {
                (success as f64 / total as f64) * 100.0
            } else {
                0.0
            };

            println!("  [监控] 统计报告:");
            println!("    • 总请求数: {}", total);
            println!("    • 成功: {} (成功率: {:.1}%)", success, success_rate);
            println!("    • 平均处理时间: {}ms", avg_time);
            println!(
                "    • 请求速率: {:.1} 请求/秒",
                total as f64 / last_report.elapsed().as_secs_f64()
            );

            last_stats = current_stats;
            last_report = Instant::now();
        }
    }

    println!("  [监控] 监控时间结束");
}

// =============================================================================
// 主函数
// =============================================================================

fn main() {
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║          简化的 Web 服务器模拟示例                   ║");
    println!("║          展示 Mini-Tokio 的并发请求处理能力          ║");
    println!("╚══════════════════════════════════════════════════════╝");

    let start = Instant::now();
    let (runtime, spawner) = MiniTokio::new();

    // 创建服务器统计
    let stats = Arc::new(ServerStats::new());

    // 启动监控任务（运行5秒）
    let stats_monitor = Arc::clone(&stats);
    spawner.spawn(async move {
        monitor_task(stats_monitor, 5).await;
    });

    // 模拟客户端连接
    println!("\n模拟 6 个客户端并发连接...");
    for client_id in 1..=6 {
        let stats_client = Arc::clone(&stats);
        let spawner_client = spawner.clone();

        spawner_client.spawn(async move {
            handle_client_connection(client_id, stats_client).await;
        });
    }

    // 添加一个控制任务：运行一段时间后关闭服务器
    let spawner_control = spawner.clone();

    spawner_control.spawn(async move {
        // 运行 6 秒后开始关闭
        Delay::new(Duration::from_secs(6)).await;
        println!("\n  [系统] 服务器运行时间结束，开始关闭...");
    });

    drop(spawner);
    runtime.run();

    let elapsed = start.elapsed();

    // 最终统计报告
    let (total, success, total_time) = stats.get_stats();
    let avg_time = if total > 0 { total_time / total } else { 0 };
    let success_rate = if total > 0 {
        (success as f64 / total as f64) * 100.0
    } else {
        0.0
    };

    println!("\n╔══════════════════════════════════════════════════════╗");
    println!("║          服务器运行完成 - 最终统计                   ║");
    println!("╚══════════════════════════════════════════════════════╝");
    println!("  • 总运行时间: {:.2?}", elapsed);
    println!("  • 总请求数: {}", total);
    println!("  • 成功请求: {} (成功率: {:.1}%)", success, success_rate);
    println!("  • 平均处理时间: {}ms", avg_time);
    println!(
        "  • 平均吞吐量: {:.1} 请求/秒",
        total as f64 / elapsed.as_secs_f64()
    );
    println!("  • 总处理时间: {}ms", total_time);

    println!("\n╔══════════════════════════════════════════════════════╗");
    println!("║          示例完成！                                  ║");
    println!("╚══════════════════════════════════════════════════════╝");
}
