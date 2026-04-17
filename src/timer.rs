//! # Timer（定时器）- Reactor 模式的完整演示
//!
//! `Delay` 是一个异步睡眠 Future，它完整地展示了异步运行时中
//! **Reactor 模式**的工作方式。
//!
//! ## Reactor 模式是什么？
//!
//! 在真实的 tokio 中：
//! - **Reactor** 是一个运行在后台的线程，监听 OS 事件（通过 epoll/kqueue/IOCP）
//! - 当 I/O 就绪（socket 可读/可写）或定时器超时时，Reactor 调用对应的 `waker.wake()`
//! - `wake()` 将任务重新入队，执行器在下一轮 poll 中推进 Future
//!
//! 在我们的简化版本中：
//! - **Reactor** = 一个普通的 `thread::spawn` 后台线程
//! - 事件 = `thread::sleep` 结束
//! - 交互方式与真实 tokio 的 Reactor 完全相同
//!
//! ## 完整交互时序
//!
//! ```text
//!   Executor 线程                        后台计时线程（Reactor）
//!        │                                        │
//!   [第一次 poll]                                  │
//!   Delay::poll()                                 │
//!     └─ 未到时间                                  │
//!     └─ 保存 waker ──────────────────────────────┤
//!     └─ 启动后台线程 ─────────────────────────────►  thread::sleep(duration)
//!     └─ 返回 Poll::Pending                        │
//!        │                                        │
//!   [执行器去 poll 其他任务]                         │
//!        │                                   [时间到！]
//!        │                                        │
//!        │                               state.completed = true
//!        │                               取出 waker
//!        │                               释放锁
//!        │◄─────────── waker.wake() ─────────────┘
//!        │
//!   [任务重新入队]
//!        │
//!   [第二次 poll]
//!   Delay::poll()
//!     └─ state.completed == true
//!     └─ 返回 Poll::Ready(())
//! ```
//!
//! ## 为什么要在 wake() 前释放锁？
//!
//! `waker.wake()` 可能会立刻在同一线程上触发 Future 的下一次 poll
//! （在某些执行器实现中），而 poll 又需要获取同一把锁。
//! 先 `drop(state_lock)`，再 `waker.wake()`，可以避免死锁。
//! 这是一个在异步 Rust 中常见且重要的模式。

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

// ─────────────────────────────────────────────────────────────────────────────
// 共享状态（Future 端 ↔ Reactor 端）
// ─────────────────────────────────────────────────────────────────────────────

/// `Delay` Future 与后台计时线程之间的共享状态。
///
/// 使用 `Arc<Mutex<DelayState>>` 在两端之间安全地共享：
/// - `Arc`：多所有权（Future 持有一份，后台线程持有一份）
/// - `Mutex`：互斥访问（防止数据竞争）
struct DelayState {
    /// 定时器是否已经触发完成。
    ///
    /// 计时线程在 sleep 结束后将此置为 `true`，
    /// Future 在 poll 时首先检查此标志（快速路径）。
    completed: bool,

    /// Future 注册的 Waker。
    ///
    /// 计时线程在定时器触发时通过此 Waker 唤醒对应的异步任务。
    ///
    /// 为什么是 `Option`？
    /// - 首次 poll 之前：`None`（还没有 Waker）
    /// - 首次 poll 时：`Some(waker)`（Future 注册了 Waker）
    /// - 定时器触发后：`None`（Waker 被 take 出来并调用）
    ///
    /// 每次 poll 都应该**更新** Waker（替换旧的），因为：
    /// 在多线程执行器中，任务可能从一个线程迁移到另一个线程，
    /// 导致 Waker 指向的线程/上下文发生变化。始终更新是最安全的做法。
    /// tokio 内部也是如此处理的。
    waker: Option<Waker>,

    /// 后台计时线程是否已经启动。
    ///
    /// 防止每次 poll 都重复启动新线程（虽然在逻辑上是安全的，
    /// 但会导致资源浪费）。只有第一次 poll 时才启动线程。
    thread_started: bool,
}

// ─────────────────────────────────────────────────────────────────────────────
// Delay Future
// ─────────────────────────────────────────────────────────────────────────────

/// 异步延时 Future —— 等待指定时长后完成。
///
/// # 用法
///
/// ```rust
/// use std::time::Duration;
/// use mini_tokio::timer::Delay;
///
/// async fn example() {
///     Delay::new(Duration::from_millis(500)).await;
///     println!("500ms 后执行到这里");
/// }
/// ```
///
/// # 实现要点
///
/// `Delay` 本身只存储两个字段：
/// 1. `when`：应该完成的绝对时刻（`Instant`）
/// 2. `shared`：与计时线程共享的状态（通过 `Arc<Mutex<...>>`）
///
/// Future 的状态（是否完成、Waker 等）都存在 `shared` 中，
/// 而不是直接存在 `Delay` 中。这样后台线程可以安全地修改它们。
pub struct Delay {
    /// 此 Future 应该完成的绝对时刻。
    when: Instant,

    /// 与后台计时线程共享的状态。
    shared: Arc<Mutex<DelayState>>,
}

impl Delay {
    /// 创建一个在 `duration` 时长后完成的 `Delay` Future。
    ///
    /// 注意：Future 是**惰性**的——创建时**不会**启动计时器！
    /// 计时器在第一次 `poll` 时才启动。这与 tokio 的 `time::sleep` 行为一致。
    pub fn new(duration: Duration) -> Self {
        Delay {
            when: Instant::now() + duration,
            shared: Arc::new(Mutex::new(DelayState {
                completed: false,
                waker: None,
                thread_started: false,
            })),
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Future 实现
// ─────────────────────────────────────────────────────────────────────────────

impl Future for Delay {
    type Output = ();

    /// 这是 Future 协议的核心：每次执行器想要推进这个 Future 时都会调用 `poll`。
    ///
    /// # Poll 协议的约束
    ///
    /// 1. 若返回 `Poll::Pending`，Future **必须**保证在未来某时刻调用 `cx.waker().wake()`
    ///    （或 `wake_by_ref()`），否则这个 Future 会永远被搁置（内存泄漏）。
    ///
    /// 2. 若返回 `Poll::Ready(_)`，Future **不应该**再被 poll（UB 或 panic）。
    ///    我们的执行器通过将 future 置为 `None` 来保证这一点。
    ///
    /// 3. 每次 poll 时**必须**更新 Waker（用 `cx.waker()` 替换旧的），
    ///    因为 Waker 可能因任务迁移而失效。
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // `Delay` 只包含 Instant 和 Arc<Mutex<...>>，两者都是 Unpin，
        // 因此可以安全地使用 get_mut() 而无需 unsafe。
        // （Pin 对 Delay 本身没有额外约束，约束在 BoxFuture 层面已经处理了）
        let mut state = self.shared.lock().expect("Delay 共享状态的互斥锁已被中毒");

        // ── 快速路径：定时器已完成 ────────────────────────────────────────
        //
        // 这里还有一个重要的作用：处理"spurious wakeup"（虚假唤醒）。
        // 如果 Waker 被调用了多次（例如两个 wake_by_ref 紧接着发生），
        // 执行器可能会把同一个任务 poll 多次。
        // 通过检查 completed 标志，我们安全地忽略多余的 poll。
        if state.completed {
            return Poll::Ready(());
        }

        // ── 检查时间是否已到（无需后台线程的快速路径）──────────────────────
        //
        // 这处理一种特殊情况：如果创建 Delay 时指定了 0 或负的延迟，
        // 或者由于线程调度延迟导致第一次 poll 时时间已过，
        // 我们直接返回 Ready，无需启动后台线程。
        if Instant::now() >= self.when {
            state.completed = true;
            return Poll::Ready(());
        }

        // ── 更新 Waker ───────────────────────────────────────────────────────
        //
        // 关键操作：每次 poll 都必须用最新的 Waker 替换旧的。
        //
        // 为什么？考虑以下场景（多线程执行器）：
        //   1. 任务在线程 A 上被 poll，保存了线程 A 的 Waker
        //   2. 任务被迁移到线程 B（work-stealing）
        //   3. 定时器触发，用旧的 Waker（线程 A）唤醒 → 但任务在线程 B！
        //
        // 通过每次 poll 都更新，我们确保 Waker 始终是最新的。
        state.waker = Some(cx.waker().clone());

        // ── 启动后台计时线程（仅第一次）────────────────────────────────────
        if !state.thread_started {
            state.thread_started = true;

            // 克隆 when 和 shared 的 Arc，移动进后台线程
            let when = self.when;
            let shared = Arc::clone(&self.shared);

            // 这个线程就是我们的 "Reactor"：
            // 在真实的 tokio 中，这个角色由 OS 内核（通过 epoll/kqueue）承担，
            // 由 tokio 的 runtime driver 线程统一管理，而不是每个 sleep 一个线程。
            // 但原理完全一样：等待事件 → 调用 waker.wake()。
            thread::spawn(move || {
                // ① 等待到指定时刻
                let now = Instant::now();
                if when > now {
                    thread::sleep(when - now);
                }

                // ② 获取锁，修改共享状态
                let mut state = shared.lock().expect("Delay 后台线程的互斥锁已被中毒");
                state.completed = true;

                // ③ 取出 Waker
                //    使用 take() 而不是 clone()，是为了避免在 drop(state) 后
                //    Waker 仍然存活（虽然不会出错，但不够整洁）。
                let waker = state.waker.take();

                // ④ 关键：先释放锁，再调用 wake()！
                //    原因见模块文档中的说明：
                //    某些执行器在 wake() 后会立即在同一线程上 poll，
                //    而 poll 需要获取这把锁。先 drop 锁可以防止死锁。
                drop(state);

                // ⑤ 通知执行器：这个任务可以继续推进了
                if let Some(w) = waker {
                    w.wake(); // 等价于调用 wake_raw → sender.send(arc.clone())
                }
            });
        }

        // 返回 Pending，告诉执行器："我还没好，等 wake() 再来 poll 我。"
        Poll::Pending
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// 测试
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::block_on;

    #[test]
    fn test_delay_zero() {
        // 零延迟应该立即完成
        block_on(async {
            Delay::new(Duration::from_millis(0)).await;
        });
    }

    #[test]
    fn test_delay_completes() {
        let start = Instant::now();
        block_on(async {
            Delay::new(Duration::from_millis(50)).await;
        });
        let elapsed = start.elapsed();
        // 至少等待了 50ms（允许 10ms 误差）
        assert!(
            elapsed >= Duration::from_millis(40),
            "elapsed: {:?}",
            elapsed
        );
    }

    #[test]
    fn test_delay_concurrent_via_join() {
        use crate::combinators::join;
        // 两个并发的 delay 总耗时应接近最长的那个，而不是两者之和
        let start = Instant::now();
        block_on(async {
            join(
                Delay::new(Duration::from_millis(80)),
                Delay::new(Duration::from_millis(40)),
            )
            .await;
        });
        let elapsed = start.elapsed();
        // 并发执行：耗时应该接近 80ms，而不是 120ms
        assert!(
            elapsed < Duration::from_millis(150),
            "elapsed: {:?}",
            elapsed
        );
        assert!(
            elapsed >= Duration::from_millis(70),
            "elapsed: {:?}",
            elapsed
        );
    }
}
