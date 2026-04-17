//! # Future 组合子（Combinators）
//!
//! 组合子是对 Future 进行"组合"的工具，它们本身也是 Future。
//! 通过组合子，我们可以描述复杂的并发关系，而无需手写状态机。
//!
//! ## 核心思想
//!
//! 组合子的关键洞察：**一个 Future 可以在内部驱动多个子 Future**。
//!
//! 当组合子的 `poll` 被执行器调用时，它可以选择 poll 它所包含的
//! 任意子 Future。子 Future 使用的 Waker 就是组合子任务自身的 Waker——
//! 任何一个子 Future 就绪时，都会唤醒同一个任务，然后整个组合子
//! 被重新 poll，继续推进所有子 Future。
//!
//! 这就是 async/await 并发（而非并行）的本质：
//! **多个 Future 共享一个任务的 Waker，在同一任务的 poll 调用中交替推进。**
//!
//! ## 与 tokio 的对应关系
//!
//! | 本模块          | tokio / futures 生态               |
//! |---------------|-----------------------------------|
//! | `join()`      | `tokio::join!` / `futures::join!` |
//! | `select()`    | `tokio::select!`                  |
//! | `yield_now()` | `tokio::task::yield_now()`        |
//! | `map()`       | `FutureExt::map()`                |
//! | `timeout()`   | `tokio::time::timeout()`          |

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

// =============================================================================
// join：并发等待两个 Future，两者都完成后返回
// =============================================================================

/// 并发驱动两个 Future，当**两者都完成**时返回结果元组。
///
/// # 与顺序 await 的根本区别
///
/// ```text
///   顺序执行（串行）：
///     let a = f1.await;   // 等 f1 完成
///     let b = f2.await;   // 再等 f2 完成
///     // 总耗时 ≈ T(f1) + T(f2)
///
///   join 并发执行：
///     let (a, b) = join(f1, f2).await;
///     // 总耗时 ≈ max(T(f1), T(f2))
/// ```
///
/// # 工作原理
///
/// `JoinFuture::poll` 每次被调用时：
/// 1. 若 f1 还未完成，poll f1
/// 2. 若 f2 还未完成，poll f2
/// 3. 两者都 Ready → 返回 `(result1, result2)`
/// 4. 否则返回 `Pending`
///
/// 当 f1 的 Waker 被触发时，整个 JoinFuture 被唤醒并重新 poll。
/// 此时 f2 也会被 poll（即使 f2 的 Waker 没触发）。
/// 这种"过度 poll"是安全且正确的，只是略有低效。
/// tokio 的 `join!` 宏通过为每个子 Future 维护独立的唤醒标志来避免过度 poll。
pub struct JoinFuture<F1, F2>
where
    F1: Future,
    F2: Future,
{
    /// 子 Future 1，已固定在堆上
    f1: Pin<Box<F1>>,
    /// 子 Future 2，已固定在堆上
    f2: Pin<Box<F2>>,
    /// f1 完成后的结果暂存区
    result1: Option<F1::Output>,
    /// f2 完成后的结果暂存区
    result2: Option<F2::Output>,
}

/// 创建一个并发等待 `f1` 和 `f2` 的 Future。
///
/// # 示例
///
/// ```rust
/// use mini_tokio::combinators::join;
/// use mini_tokio::executor::block_on;
///
/// fn main() {
///     let (a, b) = block_on(join(
///         async { 1_u32 },
///         async { "hello" },
///     ));
///     assert_eq!(a, 1);
///     assert_eq!(b, "hello");
/// }
/// ```
pub fn join<F1, F2>(f1: F1, f2: F2) -> JoinFuture<F1, F2>
where
    F1: Future,
    F2: Future,
{
    JoinFuture {
        f1: Box::pin(f1),
        f2: Box::pin(f2),
        result1: None,
        result2: None,
    }
}

impl<F1, F2> Future for JoinFuture<F1, F2>
where
    F1: Future,
    F2: Future,
{
    type Output = (F1::Output, F2::Output);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY:
        // 我们不会移动任何存储在 Pin 中的值。
        // `f1` 和 `f2` 是 `Pin<Box<F>>` 类型——Future 本身固定在堆上，
        // 这里移动的只是指针（Box），这是安全的。
        // `result1` 和 `result2` 是 Option<Output>，不涉及 Pin 约束。
        let this = unsafe { self.get_unchecked_mut() };

        // ── 尝试推进 f1（如果还未完成）──────────────────────────────────────
        if this.result1.is_none() {
            // `Pin<Box<F1>>::as_mut()` 返回 `Pin<&mut F1>`，正是 poll 所需的接收者
            if let Poll::Ready(v) = this.f1.as_mut().poll(cx) {
                this.result1 = Some(v);
            }
            // 若 f1 返回 Pending，它的内部已通过 cx.waker().clone() 注册了 Waker。
            // 下次 f1 就绪时，整个 JoinFuture 会被重新 poll。
        }

        // ── 尝试推进 f2（如果还未完成）──────────────────────────────────────
        if this.result2.is_none() {
            if let Poll::Ready(v) = this.f2.as_mut().poll(cx) {
                this.result2 = Some(v);
            }
        }

        // ── 检查是否两者都已完成 ─────────────────────────────────────────────
        if this.result1.is_some() && this.result2.is_some() {
            Poll::Ready((this.result1.take().expect("JoinFuture: result1 应为 Some"), this.result2.take().expect("JoinFuture: result2 应为 Some")))
        } else {
            // 至少有一个还在等待中。
            // 已完成的子 Future 不会再注册 Waker，
            // 未完成的子 Future 已经注册了 Waker，会在就绪时唤醒我们。
            Poll::Pending
        }
    }
}

// =============================================================================
// select：并发等待两个 Future，取最先完成的那个
// =============================================================================

/// `select` 的结果：标明哪一侧先完成了。
#[derive(Debug)]
pub enum Either<A, B> {
    /// 左侧（第一个 Future）率先完成
    Left(A),
    /// 右侧（第二个 Future）率先完成
    Right(B),
}

/// 并发驱动两个 Future，当**任意一个完成**时立即返回，另一个被丢弃。
///
/// # 行为
///
/// - 每次 poll 时，先 poll `f1`，若 `f1` Ready 则立即返回 `Either::Left`
/// - 否则再 poll `f2`，若 `f2` Ready 则立即返回 `Either::Right`
/// - 两者都 Pending 则返回 `Pending`
///
/// # 取消语义（Cancellation）
///
/// 当 `f1` 先完成时，`f2` 会被直接 drop（因为 `SelectFuture` 被 drop）。
/// 这是 Rust async 的**结构化取消**（structured cancellation）：
/// drop 一个 Future 就等于取消它。
/// Future 必须在任意 `.await` 点上都能被安全 drop，这是 Rust async 的设计保证。
///
/// # 注意
///
/// 因为先 poll `f1` 再 poll `f2`，存在轻微的偏差（bias）：
/// 如果两者同时就绪，`f1` 总会"赢"。
/// tokio 的 `select!` 宏默认也有类似的偏差，可以通过 `biased` 关键字控制。
pub struct SelectFuture<F1, F2>
where
    F1: Future,
    F2: Future,
{
    f1: Pin<Box<F1>>,
    f2: Pin<Box<F2>>,
}

/// 创建一个并发等待 `f1` 和 `f2`、取最先完成者的 Future。
pub fn select<F1, F2>(f1: F1, f2: F2) -> SelectFuture<F1, F2>
where
    F1: Future,
    F2: Future,
{
    SelectFuture {
        f1: Box::pin(f1),
        f2: Box::pin(f2),
    }
}

impl<F1, F2> Future for SelectFuture<F1, F2>
where
    F1: Future,
    F2: Future,
{
    type Output = Either<F1::Output, F2::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: 同 JoinFuture，不移动 Pin 内部的值。
        let this = unsafe { self.get_unchecked_mut() };

        // 先 poll f1
        if let Poll::Ready(v) = this.f1.as_mut().poll(cx) {
            // f1 率先完成，f2 在 SelectFuture drop 时被取消
            return Poll::Ready(Either::Left(v));
        }

        // 再 poll f2
        if let Poll::Ready(v) = this.f2.as_mut().poll(cx) {
            return Poll::Ready(Either::Right(v));
        }

        // 两者都 Pending，等待任意一个唤醒我们
        Poll::Pending
    }
}

// =============================================================================
// yield_now：主动让出执行权，允许其他任务运行
// =============================================================================

/// 主动让出当前任务的执行权，使执行器可以运行其他就绪任务。
///
/// # 行为
///
/// - 第一次 poll：设置 `yielded = true`，立即调用 `wake_by_ref()`，返回 `Pending`
/// - 第二次 poll：`yielded == true`，返回 `Ready`
///
/// 调用 `wake_by_ref()` 会**立即**将当前任务重新入队，但执行器
/// 会先运行队列中其他已就绪的任务，然后再回来 poll 这个任务。
///
/// # 使用场景
///
/// 1. **CPU 密集型计算**：在长循环中插入 `yield_now().await`，
///    避免单个任务长期独占执行器线程，饿死其他任务。
///
/// 2. **测试调度公平性**：在测试中控制任务执行顺序。
///
/// # 与 tokio::task::yield_now() 的关系
///
/// tokio 的实现原理完全相同，只是有额外的优化（例如避免在单任务时的无谓来回）。
///
/// # 示例
///
/// ```rust
/// use mini_tokio::combinators::yield_now;
///
/// async fn cpu_heavy_task() {
///     for i in 0..1_000_000 {
///         // 每 1000 次迭代让出一次执行权
///         if i % 1000 == 0 {
///             yield_now().await;
///         }
///         // ... 计算 ...
///     }
/// }
/// ```
pub struct YieldNow {
    /// 是否已经 yield 过一次
    yielded: bool,
}

/// 创建一个让出当前执行权的 Future。
pub fn yield_now() -> YieldNow {
    YieldNow { yielded: false }
}

impl Future for YieldNow {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // YieldNow 只包含 bool（Unpin），可以安全使用 get_mut()
        let this = self.get_mut();

        if this.yielded {
            // 第二次被 poll：已经 yield 过了，直接完成
            Poll::Ready(())
        } else {
            // 第一次被 poll：
            // 1. 标记已 yield（下次 poll 会返回 Ready）
            this.yielded = true;
            // 2. 立即通知执行器"我已经就绪了"（将自身重新入队）
            //    使用 wake_by_ref 而不是 wake，因为我们不消费 Waker
            //    （cx 仍然需要使用它）
            cx.waker().wake_by_ref();
            // 3. 返回 Pending，让执行器先去运行其他任务
            Poll::Pending
        }
    }
}

// =============================================================================
// map：对 Future 的输出值进行变换
// =============================================================================

/// 对 Future 的输出值应用一个变换函数，类似 `Iterator::map`。
///
/// # 示例
///
/// ```rust
/// use mini_tokio::combinators::map;
/// use mini_tokio::executor::block_on;
///
/// fn main() {
///     let f = map(async { 21_u32 }, |x| x * 2);
///     let result = block_on(f);
///     assert_eq!(result, 42);
/// }
/// ```
pub struct MapFuture<F, Func>
where
    F: Future,
{
    inner: Pin<Box<F>>,
    func: Option<Func>,
}

/// 创建一个对 `future` 的输出应用 `f` 变换的 Future。
pub fn map<F, Func, B>(future: F, f: Func) -> MapFuture<F, Func>
where
    F: Future,
    Func: FnOnce(F::Output) -> B,
{
    MapFuture {
        inner: Box::pin(future),
        func: Some(f),
    }
}

impl<F, Func, B> Future for MapFuture<F, Func>
where
    F: Future,
    Func: FnOnce(F::Output) -> B,
{
    type Output = B;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: 不移动 Pin 内部的值（inner 是 Pin<Box<F>>，固定在堆上）
        let this = unsafe { self.get_unchecked_mut() };

        match this.inner.as_mut().poll(cx) {
            Poll::Ready(v) => {
                // 取出变换函数（只能调用一次，用 Option 保证）
                let func = this
                    .func
                    .take()
                    .expect("MapFuture 被 poll 了两次（已返回 Ready）");
                Poll::Ready(func(v))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

// =============================================================================
// timeout：为 Future 添加超时
// =============================================================================

/// 超时错误：Future 在规定时间内未完成。
#[derive(Debug, PartialEq)]
pub struct Elapsed;

impl std::fmt::Display for Elapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "操作超时（elapsed）")
    }
}

/// 为 Future 设置超时时间。
///
/// 若 `future` 在 `duration` 内完成，返回 `Ok(output)`；
/// 否则返回 `Err(Elapsed)`。
///
/// # 实现方式
///
/// `TimeoutFuture` 内部同时驱动：
/// 1. 原始 Future（`inner`）
/// 2. 一个 `Delay` 计时器（`delay`）
///
/// 本质上是一个特化的 `select`：
/// - 若 `inner` 先完成 → `Ok(value)`
/// - 若 `delay` 先完成 → `Err(Elapsed)`
///
/// 这与 `tokio::time::timeout` 的实现原理完全相同。
pub struct TimeoutFuture<F: Future> {
    inner: Pin<Box<F>>,
    delay: Pin<Box<crate::timer::Delay>>,
}

/// 为 `future` 添加 `duration` 超时限制。
pub fn timeout<F: Future>(future: F, duration: std::time::Duration) -> TimeoutFuture<F> {
    TimeoutFuture {
        inner: Box::pin(future),
        delay: Box::pin(crate::timer::Delay::new(duration)),
    }
}

impl<F: Future> Future for TimeoutFuture<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: 不移动 Pin 内的值
        let this = unsafe { self.get_unchecked_mut() };

        // 先 poll 原始 Future（优先完成）
        if let Poll::Ready(v) = this.inner.as_mut().poll(cx) {
            return Poll::Ready(Ok(v));
        }

        // 再检查超时计时器
        if let Poll::Ready(()) = this.delay.as_mut().poll(cx) {
            return Poll::Ready(Err(Elapsed));
        }

        Poll::Pending
    }
}

// =============================================================================
// 测试
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::block_on;
    use crate::timer::Delay;
    use std::time::{Duration, Instant};

    #[test]
    fn test_join_both_immediate() {
        let (a, b) = block_on(join(async { 1_u32 }, async { "hi" }));
        assert_eq!(a, 1);
        assert_eq!(b, "hi");
    }

    #[test]
    fn test_join_concurrent_timing() {
        // join 应该并发执行，总时间接近最长的那个
        let start = Instant::now();
        block_on(join(
            Delay::new(Duration::from_millis(60)),
            Delay::new(Duration::from_millis(30)),
        ));
        let elapsed = start.elapsed();
        // 并发：应该接近 60ms，而不是 90ms
        assert!(
            elapsed < Duration::from_millis(120),
            "elapsed: {:?}",
            elapsed
        );
        assert!(
            elapsed >= Duration::from_millis(50),
            "elapsed: {:?}",
            elapsed
        );
    }

    #[test]
    fn test_select_picks_faster() {
        let start = Instant::now();
        let result = block_on(select(
            Delay::new(Duration::from_millis(200)),
            Delay::new(Duration::from_millis(30)),
        ));
        let elapsed = start.elapsed();

        // 右侧更快，应该返回 Right
        assert!(matches!(result, Either::Right(())));
        // 总耗时接近 30ms，不是 200ms
        assert!(
            elapsed < Duration::from_millis(100),
            "elapsed: {:?}",
            elapsed
        );
    }

    #[test]
    fn test_select_left_wins_when_both_ready() {
        // 两个立即就绪的 Future，左侧应该赢（因为先 poll f1）
        let result = block_on(select(async { "left" }, async { "right" }));
        assert!(matches!(result, Either::Left("left")));
    }

    #[test]
    fn test_yield_now_allows_other_tasks() {
        use crate::executor::MiniTokio;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let counter = Arc::new(AtomicUsize::new(0));
        let (runtime, spawner) = MiniTokio::new();

        // 任务 1：yield 后再递增计数
        let c1 = Arc::clone(&counter);
        spawner.spawn(async move {
            yield_now().await; // 让出，允许任务 2 先运行
            c1.fetch_add(10, Ordering::SeqCst);
        });

        // 任务 2：直接递增计数（不 yield）
        let c2 = Arc::clone(&counter);
        spawner.spawn(async move {
            c2.fetch_add(1, Ordering::SeqCst);
        });

        drop(spawner);
        runtime.run();

        // 两个任务都完成了
        assert_eq!(counter.load(Ordering::SeqCst), 11);
    }

    #[test]
    fn test_map_transforms_output() {
        let result = block_on(map(async { 21_u32 }, |x| x * 2));
        assert_eq!(result, 42);
    }

    #[test]
    fn test_map_with_delay() {
        let result = block_on(map(
            async {
                Delay::new(Duration::from_millis(20)).await;
                100_u32
            },
            |x| format!("value={}", x),
        ));
        assert_eq!(result, "value=100");
    }

    #[test]
    fn test_timeout_succeeds() {
        let result = block_on(timeout(
            async {
                Delay::new(Duration::from_millis(20)).await;
                42_u32
            },
            Duration::from_millis(200),
        ));
        assert_eq!(result, Ok(42));
    }

    #[test]
    fn test_timeout_elapses() {
        let result = block_on(timeout(
            Delay::new(Duration::from_millis(300)),
            Duration::from_millis(30),
        ));
        assert_eq!(result, Err(Elapsed));
    }
}
