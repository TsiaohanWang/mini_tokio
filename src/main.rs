//! # Mini-Tokio 异步运行时 - 完整演示
//!
//! 本文件通过 5 个递进式示例，展示自制异步运行时的各项核心功能：
//!
//! 1. **基础并发**：多任务同时运行，互不阻塞
//! 2. **block_on**：在同步代码中运行带返回值的异步 Future
//! 3. **join**：同时等待多个 Future，并发执行
//! 4. **select**：多个 Future 竞速，取最先完成的
//! 5. **组合子链**：map、timeout、yield_now 等高级组合

mod combinators;
mod executor;
mod task;
mod timer;
mod waker;

use combinators::{join, map, select, timeout, yield_now, Either};
use executor::{block_on, MiniTokio};
use timer::Delay;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

// ─────────────────────────────────────────────────────────────────────────────
// 辅助宏：打印带分隔线的章节标题
// ─────────────────────────────────────────────────────────────────────────────

macro_rules! section {
    ($title:expr) => {
        println!();
        println!("╔══════════════════════════════════════════════════════╗");
        println!("║  {}  ", $title);
        println!("╚══════════════════════════════════════════════════════╝");
    };
}

macro_rules! subsection {
    ($title:expr) => {
        println!();
        println!("  ── {} ──", $title);
    };
}

// ─────────────────────────────────────────────────────────────────────────────
// 主函数
// ─────────────────────────────────────────────────────────────────────────────

fn main() {
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║         Mini-Tokio 异步运行时演示                    ║");
    println!("║                                                      ║");
    println!("║  实现组件：                                           ║");
    println!("║    • task.rs     - 任务（Task）封装                   ║");
    println!("║    • waker.rs    - 自定义 Waker（RawWaker + vtable）  ║");
    println!("║    • executor.rs - 执行器（MiniTokio + Spawner）      ║");
    println!("║    • timer.rs    - Delay Future（Reactor 模式演示）   ║");
    println!("║    • combinators.rs - join / select / map / timeout  ║");
    println!("╚══════════════════════════════════════════════════════╝");

    demo_01_basic_concurrency();
    demo_02_block_on();
    demo_03_join();
    demo_04_select();
    demo_05_combinators();
    demo_06_arc_refcount();
    demo_07_yield_now();

    println!();
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║              全部演示完成！                           ║");
    println!("╚══════════════════════════════════════════════════════╝");
}

// ─────────────────────────────────────────────────────────────────────────────
// 示例 1：基础并发
// ─────────────────────────────────────────────────────────────────────────────

/// 展示多个异步任务如何"并发"执行（注意：是并发，不是并行）。
///
/// 关键观察：
/// - Task 2（100ms）会在 Task 1（200ms）之前完成
/// - 总耗时接近 200ms，而非 300ms（300ms 是串行耗时）
/// - 这说明任务在"等待"时，执行器可以去运行其他任务
///
/// # 运行时内部发生了什么？
///
/// ```text
///   t=0ms:   Executor recv Task1 → poll → Delay::poll → Pending（启动 200ms 计时线程）
///   t=0ms:   Executor recv Task2 → poll → Delay::poll → Pending（启动 100ms 计时线程）
///   t=0ms:   Executor recv() 阻塞，等待新任务...
///   t=100ms: Task2 的计时线程完成 → waker.wake() → Task2 重新入队
///   t=100ms: Executor recv Task2 → poll → Delay::poll → Ready → 打印 "Task 2 完成"
///   t=200ms: Task1 的计时线程完成 → waker.wake() → Task1 重新入队
///   t=200ms: Executor recv Task1 → poll → Delay::poll → Ready → 打印 "Task 1 完成"
///   t=200ms: 所有 Sender 已 drop → recv() 返回 Err → run() 退出
/// ```
fn demo_01_basic_concurrency() {
    section!("示例 1：基础并发任务");
    println!("  观察：Task 2（100ms）应比 Task 1（200ms）先完成");
    println!("  总耗时应接近 200ms，而非串行的 300ms");

    let start = Instant::now();
    let (runtime, spawner) = MiniTokio::new();

    // Task 1：等待 200ms
    let start1 = start;
    spawner.spawn(async move {
        println!("  [Task 1] 开始 (t={:.0?})", start1.elapsed());
        Delay::new(Duration::from_millis(200)).await;
        println!("  [Task 1] 完成 (t={:.0?})", start1.elapsed());
    });

    // Task 2：等待 100ms（应该先完成）
    let start2 = start;
    spawner.spawn(async move {
        println!("  [Task 2] 开始 (t={:.0?})", start2.elapsed());
        Delay::new(Duration::from_millis(100)).await;
        println!("  [Task 2] 完成 (t={:.0?})", start2.elapsed());
    });

    // 关键：drop(spawner) 之后，当所有任务也完成时，run() 才能返回。
    // 如果不 drop(spawner)，Channel 的 Sender 计数永远 >= 1，run() 会永远阻塞。
    drop(spawner);
    runtime.run();

    let elapsed = start.elapsed();
    println!();
    println!("  总耗时: {:.0?}（预期接近 200ms）", elapsed);
    assert!(elapsed < Duration::from_millis(400), "任务没有并发执行！");
}

// ─────────────────────────────────────────────────────────────────────────────
// 示例 2：block_on
// ─────────────────────────────────────────────────────────────────────────────

/// 展示 `block_on`：在同步代码中运行一个 Future 并获取返回值。
///
/// 与 `MiniTokio::run()` 不同，`block_on` 可以：
/// 1. 返回任意类型（不限于 `()`）
/// 2. 不要求 Future 是 `Send`
/// 3. 不需要显式 drop(spawner)
///
/// # 内部原理
///
/// `block_on` 使用 `thread::park/unpark` 作为挂起/唤醒机制：
/// - Waker 持有当前线程的 handle
/// - Future 返回 Pending 时，`thread::park()` 挂起调用线程
/// - Reactor 调用 `waker.wake()` → `thread::unpark()` → 线程恢复
fn demo_02_block_on() {
    section!("示例 2：block_on（同步等待带返回值的 Future）");

    subsection!("2a. 直接返回值");
    let result = block_on(async { 42_u32 });
    println!("  block_on(async {{ 42 }}) = {}", result);
    assert_eq!(result, 42);

    subsection!("2b. 带延迟的计算");
    let start = Instant::now();
    let result = block_on(async {
        println!("  开始异步计算...");
        Delay::new(Duration::from_millis(150)).await;
        println!("  计算完成（等待了 150ms）");
        2024_u32
    });
    println!("  结果: {}, 耗时: {:.0?}", result, start.elapsed());
    assert_eq!(result, 2024);

    subsection!("2c. 返回字符串");
    let msg = block_on(async {
        Delay::new(Duration::from_millis(50)).await;
        String::from("Hello from async!")
    });
    println!("  结果: \"{}\"", msg);

    subsection!("2d. 返回 Result");
    let result: Result<u32, &str> = block_on(async {
        Delay::new(Duration::from_millis(10)).await;
        Ok(100)
    });
    println!("  Result: {:?}", result);
}

// ─────────────────────────────────────────────────────────────────────────────
// 示例 3：join - 并发等待多个 Future
// ─────────────────────────────────────────────────────────────────────────────

/// 展示 `join`：同时驱动两个 Future，两者都完成后返回结果元组。
///
/// # 核心概念
///
/// `join` 的关键：**两个 Future 共享同一个 Waker（同一个任务）**。
///
/// 内部状态机（伪代码）：
/// ```text
/// loop {
///     if !f1_done { poll(f1, waker) }  // 用同一个 waker
///     if !f2_done { poll(f2, waker) }  // 用同一个 waker
///     if f1_done && f2_done { return (r1, r2) }
///     park()  // 任意一个子 Future 的 Waker 触发都会唤醒整个任务
/// }
/// ```
///
/// 这比创建两个独立的任务更高效（无额外的 Arc/Channel 开销），
/// 但代价是任一子 Future 就绪时，所有子 Future 都会被重新 poll。
fn demo_03_join() {
    section!("示例 3：join（并发等待两个 Future）");

    subsection!("3a. 两个立即完成的 Future");
    let (a, b) = block_on(join(async { 1_u32 }, async { "world" }));
    println!("  join(1, \"world\") = ({}, \"{}\")", a, b);

    subsection!("3b. 并发计时（总耗时 ≈ max(80ms, 40ms) = 80ms）");
    let start = Instant::now();
    let ((), ()) = block_on(join(
        Delay::new(Duration::from_millis(80)),
        Delay::new(Duration::from_millis(40)),
    ));
    println!(
        "  join(80ms, 40ms) 完成，耗时: {:.0?}（串行需 120ms）",
        start.elapsed()
    );

    subsection!("3c. 在任务中使用 join（展示完整执行器流程）");
    let start = Instant::now();
    let (runtime, spawner) = MiniTokio::new();

    spawner.spawn(async move {
        println!("  开始 join 两个并发 Future...");
        let (result_a, result_b) = join(
            // Future A：等待 120ms，然后返回值
            async {
                Delay::new(Duration::from_millis(120)).await;
                "Future A 的结果"
            },
            // Future B：等待 60ms，然后返回值
            async {
                Delay::new(Duration::from_millis(60)).await;
                "Future B 的结果"
            },
        )
        .await;

        println!("  A = \"{}\"", result_a);
        println!("  B = \"{}\"", result_b);
        println!(
            "  两者都完成，耗时: {:.0?}（预期 ~120ms，串行需 180ms）",
            start.elapsed()
        );
    });

    drop(spawner);
    runtime.run();
}

// ─────────────────────────────────────────────────────────────────────────────
// 示例 4：select - 多 Future 竞速
// ─────────────────────────────────────────────────────────────────────────────

/// 展示 `select`：同时驱动两个 Future，取最先完成的那个。
///
/// # 取消语义（Cancellation）
///
/// 当一个 Future 率先完成时，另一个 Future 会被 **drop**（取消）。
/// 在 Rust 中，drop 一个 Future 就等于取消它——这是安全的，因为：
/// 1. Rust 的所有权系统保证 Future 在任意 `.await` 点上都能被安全 drop
/// 2. RAII 确保 Future 内的资源（文件、锁等）被正确释放
///
/// 这是 Rust async 的"结构化并发"保证，与 C++ 或 Go 的取消机制相比更安全。
fn demo_04_select() {
    section!("示例 4：select（多 Future 竞速，取最先完成者）");

    subsection!("4a. 右侧更快（100ms vs 300ms）");
    let start = Instant::now();
    let winner = block_on(select(
        Delay::new(Duration::from_millis(300)),
        Delay::new(Duration::from_millis(100)),
    ));
    match winner {
        Either::Left(()) => println!("  左侧（300ms）赢了？不应该！"),
        Either::Right(()) => println!("  右侧（100ms）率先完成！耗时: {:.0?}", start.elapsed()),
    }

    subsection!("4b. 左侧更快（50ms vs 200ms）");
    let start = Instant::now();
    let winner = block_on(select(
        async {
            Delay::new(Duration::from_millis(50)).await;
            "快速操作"
        },
        async {
            Delay::new(Duration::from_millis(200)).await;
            "慢速操作"
        },
    ));
    match winner {
        Either::Left(v) => println!("  左侧率先完成: \"{}\", 耗时: {:.0?}", v, start.elapsed()),
        Either::Right(v) => println!("  右侧率先完成: \"{}\", 耗时: {:.0?}", v, start.elapsed()),
    }

    subsection!("4c. 用 timeout() 组合子实现超时模式");
    // timeout() 内部就是 select(inner, Delay)，这里直接展示其等价写法
    let start = Instant::now();
    let (runtime, spawner) = MiniTokio::new();

    spawner.spawn(async move {
        println!("  开始一个 \"可能很慢\" 的操作（500ms），超时限制 150ms...");

        // 用 timeout 组合子：若 Future 在 duration 内完成则 Ok，否则 Err(Elapsed)
        let result = timeout(
            async {
                Delay::new(Duration::from_millis(500)).await;
                "操作成功完成"
            },
            Duration::from_millis(150),
        )
        .await;

        match result {
            Ok(msg) => println!("  成功: {}", msg),
            Err(_) => println!("  操作超时！耗时: {:.0?}", start.elapsed()),
        }
    });

    drop(spawner);
    runtime.run();
}

// ─────────────────────────────────────────────────────────────────────────────
// 示例 5：高级组合子
// ─────────────────────────────────────────────────────────────────────────────

/// 展示 `map`、`timeout`、`yield_now` 等组合子。
fn demo_05_combinators() {
    section!("示例 5：高级组合子（map、timeout、yield_now）");

    subsection!("5a. map：变换 Future 的输出");
    let result = block_on(map(
        async {
            Delay::new(Duration::from_millis(30)).await;
            21_u32
        },
        |x| x * 2,
    ));
    println!("  map(async {{ 21 }}, |x| x * 2) = {}", result);
    assert_eq!(result, 42);

    subsection!("5b. map：类型转换");
    let result = block_on(map(async { 42_u32 }, |n| format!("答案是 {}", n)));
    println!("  map(async {{ 42 }}, to_string) = \"{}\"", result);

    subsection!("5c. timeout：在限时内完成（成功）");
    let result = block_on(timeout(
        async {
            Delay::new(Duration::from_millis(50)).await;
            "操作结果"
        },
        Duration::from_millis(300),
    ));
    println!("  timeout(50ms, 300ms限制) = {:?}", result);

    subsection!("5d. timeout：超出时间限制（失败）");
    let start = Instant::now();
    let result = block_on(timeout(
        Delay::new(Duration::from_millis(500)),
        Duration::from_millis(80),
    ));
    println!(
        "  timeout(500ms操作, 80ms限制) = {:?}, 耗时: {:.0?}",
        result,
        start.elapsed()
    );

    subsection!("5e. 链式组合子");
    // 将多个组合子链接起来
    let result = block_on(map(
        timeout(
            map(
                async {
                    Delay::new(Duration::from_millis(20)).await;
                    10_u32
                },
                |x| x + 5,
            ),
            Duration::from_millis(200),
        ),
        |r| r.map(|n| n * 2),
    ));
    println!("  map(timeout(map(10→15), 200ms), *2) = {:?}", result);
    // 预期: Ok(30)（10 + 5 = 15, 15 * 2 = 30，在 200ms 内完成）
}

// ─────────────────────────────────────────────────────────────────────────────
// 示例 6：Arc 引用计数可视化
// ─────────────────────────────────────────────────────────────────────────────

/// 这个示例直观展示 Arc<Task> 的引用计数变化，
/// 帮助理解 Waker 是如何通过引用计数管理任务生命周期的。
///
/// # 引用计数的意义
///
/// Arc<Task> 的引用计数反映了"有多少个地方持有这个任务的引用"：
/// - 执行器队列中：+1
/// - 每个 Waker 中：+1（waker.rs 中通过 vtable 管理）
/// - 任务完成后：全部归零，Task 被释放
fn demo_06_arc_refcount() {
    section!("示例 6：Arc<Task> 引用计数追踪");

    use std::sync::mpsc;

    // 用于通信的通道
    let (tx, rx) = mpsc::sync_channel::<Arc<task::Task>>(10);

    // 创建一个简单的永不完成的 Future 来观察引用计数
    let task = task::Task::new(
        async {
            // 这个 Future 永远不完成（仅用于演示）
            // 在真实代码中，这会是一个内存泄漏！
        },
        tx.clone(),
    );

    println!(
        "  创建 Task 后，Arc 引用计数 = {}",
        Arc::strong_count(&task)
    );
    assert_eq!(Arc::strong_count(&task), 1);

    // 模拟 Waker 持有一个引用
    let waker = waker::task_waker(Arc::clone(&task));
    println!(
        "  创建 Waker 后，Arc 引用计数 = {} (waker 持有 1 份)",
        Arc::strong_count(&task)
    );
    assert_eq!(Arc::strong_count(&task), 2);

    // 模拟 Waker 被克隆（例如 cx.waker().clone() 在 Future 内部）
    let waker2 = waker.clone();
    println!(
        "  克隆 Waker 后，Arc 引用计数 = {} (两个 waker 各持 1 份)",
        Arc::strong_count(&task)
    );
    assert_eq!(Arc::strong_count(&task), 3);

    // drop waker2
    drop(waker2);
    println!(
        "  drop(waker2) 后，Arc 引用计数 = {}",
        Arc::strong_count(&task)
    );
    assert_eq!(Arc::strong_count(&task), 2);

    // wake() 会：1. 发送 Arc clone 到队列 (+1)，2. 消费 waker (-1)
    // 净效果：引用计数不变，但队列中多了一个引用
    waker.wake(); // 消费 waker，将任务发入 tx 队列
    println!(
        "  waker.wake() 后，Arc 引用计数 = {} (1 份在队列中)",
        Arc::strong_count(&task)
    );
    // 此时：task (1) + 队列中的 clone (1) = 2
    assert_eq!(Arc::strong_count(&task), 2);

    // 取出队列中的任务（模拟 executor.recv()）
    let queued_task = rx.try_recv().unwrap();
    println!(
        "  recv() 取出后，Arc 引用计数 = {} (queued_task + task)",
        Arc::strong_count(&task)
    );

    // 执行器 poll 完后 drop queued_task
    drop(queued_task);
    println!(
        "  drop(queued_task) 后，Arc 引用计数 = {} (仅剩 task 自身)",
        Arc::strong_count(&task)
    );
    assert_eq!(Arc::strong_count(&task), 1);

    // 最终 drop task，引用计数降为 0，Task 被释放
    drop(task);
    println!("  drop(task) 后，Task 已被完全释放（引用计数 = 0）");
    drop(tx); // 清理 tx
    println!("  ✓ 引用计数管理正确，无内存泄漏");
}

// ─────────────────────────────────────────────────────────────────────────────
// 示例 7：yield_now 与任务调度公平性
// ─────────────────────────────────────────────────────────────────────────────

/// 展示 `yield_now` 如何允许其他任务运行，避免饿死。
///
/// 在单线程执行器中，如果一个任务有大量计算工作，
/// 它可以主动 `yield_now()` 让出执行权，使其他任务有机会运行。
fn demo_07_yield_now() {
    section!("示例 7：yield_now（主动让出执行权）");

    let log: Arc<std::sync::Mutex<Vec<&'static str>>> = Arc::new(std::sync::Mutex::new(Vec::new()));

    let (runtime, spawner) = MiniTokio::new();

    // 任务 A：yield 后才继续
    let log_a = Arc::clone(&log);
    spawner.spawn(async move {
        log_a.lock().unwrap().push("A: 开始");
        yield_now().await; // 让出执行权
        log_a.lock().unwrap().push("A: yield 后继续");
        yield_now().await; // 再次让出
        log_a.lock().unwrap().push("A: 完成");
    });

    // 任务 B：不 yield，直接完成
    let log_b = Arc::clone(&log);
    spawner.spawn(async move {
        log_b.lock().unwrap().push("B: 开始并直接完成");
    });

    // 任务 C：在两次 yield 之间插入
    let log_c = Arc::clone(&log);
    spawner.spawn(async move {
        log_c.lock().unwrap().push("C: 开始");
        yield_now().await;
        log_c.lock().unwrap().push("C: 完成");
    });

    drop(spawner);
    runtime.run();

    let events = log.lock().unwrap();
    println!("  执行顺序（展示 yield 如何影响调度）：");
    for (i, event) in events.iter().enumerate() {
        println!("    {}. {}", i + 1, event);
    }

    subsection!("数值验证：多任务并发完成计数");
    let counter = Arc::new(AtomicUsize::new(0));
    let (runtime2, spawner2) = MiniTokio::new();

    for i in 0..10 {
        let c = Arc::clone(&counter);
        let delay_ms = ((i % 3) + 1) * 20; // 20ms, 40ms, 60ms 循环
        spawner2.spawn(async move {
            Delay::new(Duration::from_millis(delay_ms)).await;
            c.fetch_add(1, Ordering::SeqCst);
        });
    }

    let start = Instant::now();
    drop(spawner2);
    runtime2.run();

    println!(
        "  10 个任务全部完成：计数 = {}",
        counter.load(Ordering::SeqCst)
    );
    println!(
        "  总耗时: {:.0?}（预期接近 60ms，串行需约 400ms）",
        start.elapsed()
    );
    assert_eq!(counter.load(Ordering::SeqCst), 10);
}
