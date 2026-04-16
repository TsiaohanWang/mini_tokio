//! # Executor（执行器）- 驱动异步任务运行的调度核心
//!
//! ## 架构概览
//!
//! ```text
//!
//!   ┌─────────────────────────────────────────────────────────────┐
//!   │                      Mini-Tokio Runtime                      │
//!   │                                                               │
//!   │   Spawner            任务队列（mpsc Channel）                  │
//!   │  ┌────────┐  spawn  ┌──────────────────────────┐            │
//!   │  │ sender ├────────►│  Arc<Task>  Arc<Task> ... │            │
//!   │  └────────┘         └────────────┬─────────────┘            │
//!   │                                  │ recv()                    │
//!   │                                  ▼                           │
//!   │                         ┌─────────────────┐                 │
//!   │                         │   Executor 循环  │                 │
//!   │                         │  while let Ok(t) │                 │
//!   │                         │    = recv() {    │                 │
//!   │                         │    t.poll()      │                 │
//!   │                         │  }               │                 │
//!   │                         └────────┬────────┘                 │
//!   │                                  │ task.poll()              │
//!   │          ┌───────────────────────┘                          │
//!   │          ▼                                                    │
//!   │   ┌─────────────┐   Poll::Pending    ┌───────────────────┐  │
//!   │   │    Future   │ ─────────────────► │   Reactor（例如   │  │
//!   │   │   (pinned)  │   保存 Waker       │   计时线程/epoll）│  │
//!   │   └─────────────┘                    └────────┬──────────┘  │
//!   │          ▲                                     │             │
//!   │          │        waker.wake()                 │             │
//!   │          │    将 Arc<Task> 发入队列 ◄───────────┘             │
//!   │          │                                                    │
//!   │          └──── Executor 再次 recv，再次 poll ─────────────── │
//!   └─────────────────────────────────────────────────────────────┘
//!
//! ```
//!
//! ## Channel 生命周期 & run() 的退出条件
//!
//! `run()` 的终止依赖于 mpsc Channel 的自然关闭：
//!
//! ```text
//!   所有 SyncSender 被 drop 时，recv() 返回 Err → 循环退出
//!
//!   Sender 的持有者：
//!     1. Spawner（用户持有）            → 用户调用 drop(spawner) 后 -1
//!     2. 每个 Arc<Task> 内部的 sender   → Task 完成被 drop 后 -1
//!
//!   因此：drop(spawner) + 所有任务完成 = Channel 关闭 = run() 返回
//! ```

use std::future::Future;
use std::mem::ManuallyDrop;

use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::Arc;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use crate::task::Task;

// ─────────────────────────────────────────────────────────────────────────────
// MiniTokio：执行器本体
// ─────────────────────────────────────────────────────────────────────────────

/// 单线程异步执行器。
///
/// 持有任务队列的接收端（`Receiver`），在 `run()` 中循环取出并驱动任务。
///
/// # 与 Spawner 的分离
///
/// `MiniTokio`（执行器）和 `Spawner`（生成器）被有意分为两个结构体：
///
/// - **`MiniTokio`** 只持有 `Receiver`，**不持有** `Sender`。
///   这非常关键：如果执行器自己也持有 Sender，Channel 永远不会关闭，
///   `run()` 会永远阻塞。
///
/// - **`Spawner`** 持有 `Sender`，用户通过它提交任务。
///   用户 `drop(spawner)` 后，Spawner 的 Sender 引用消失；
///   所有运行中的任务完成（Task drop → Task.sender drop）后，
///   最后一个 Sender 归零，Channel 自然关闭，`run()` 退出。
///
/// 这与 tokio 的 `Runtime` + `Handle` 设计思路相同：
/// `Runtime` 拥有执行器，`Handle` 是轻量的 clone-able 任务提交句柄。
pub struct MiniTokio {
    receiver: Receiver<Arc<Task>>,
}

/// 任务生成器（可以 Clone）。
///
/// 通过 clone，可以在多个地方并发提交任务。
/// 所有 `Spawner` 的 clone 共享同一个 Channel 的 Sender 端。
#[derive(Clone)]
pub struct Spawner {
    sender: SyncSender<Arc<Task>>,
}

// ─────────────────────────────────────────────────────────────────────────────
// MiniTokio 实现
// ─────────────────────────────────────────────────────────────────────────────

impl MiniTokio {
    /// 创建执行器和配套的生成器。
    ///
    /// 内部使用有界同步 Channel（`sync_channel`）：
    /// - **有界**：防止任务积压无限增长，提供背压（back pressure）
    /// - **同步**：`SyncSender::send()` 在队列满时会阻塞（而非 panic）
    ///
    /// 队列大小设为 10_000，在实践中对于教学场景绰绰有余。
    /// tokio 内部使用的是无界队列（配合 work-stealing 调度器）。
    pub fn new() -> (MiniTokio, Spawner) {
        let (sender, receiver) = mpsc::sync_channel(10_000);
        (MiniTokio { receiver }, Spawner { sender })
    }

    /// 启动执行器的事件循环。
    ///
    /// **阻塞当前线程**，持续从任务队列中取出 `Arc<Task>` 并调用 `task.poll()`，
    /// 直到 Channel 的所有 Sender 都被 drop（即所有任务完成且 Spawner 被 drop）。
    ///
    /// # 单线程 vs 多线程
    ///
    /// 当前实现是**单线程**的：所有任务在调用 `run()` 的线程上顺序执行。
    /// 但"顺序执行"≠"串行等待"：当一个 Future 返回 `Pending` 时，
    /// 执行器立刻去 poll 下一个就绪的任务，而不是阻塞等待。
    ///
    /// 多线程扩展思路（tokio 的做法）：
    /// 1. 使用无界并发队列（crossbeam-deque）代替 mpsc
    /// 2. 启动 N 个 worker 线程，每个都从队列取任务
    /// 3. 实现 work-stealing：空闲线程从繁忙线程"偷"任务
    pub fn run(&self) {
        // `recv()` 阻塞直到有任务到来，或者 Channel 关闭（返回 Err）
        while let Ok(task) = self.receiver.recv() {
            // 驱动任务前进一步（一次 poll）
            // 若 Future 返回 Pending，poll() 内部已通过 Waker 注册了回调，
            // 之后 Reactor 会在合适时机调用 wake()，将任务重新发入队列
            task.poll();
        }
        // 到达这里：Channel 已关闭，所有任务已完成，所有 Spawner 已 drop
    }
}

impl Default for MiniTokio {
    fn default() -> Self {
        MiniTokio::new().0
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Spawner 实现
// ─────────────────────────────────────────────────────────────────────────────

impl Spawner {
    /// 将一个 Future 包装为 Task，提交到执行器队列。
    ///
    /// Future 必须是 `Send + 'static`，因为它可能在不同线程上被 poll，
    /// 且其生命周期必须独立于调用栈。
    ///
    /// # 内部流程
    ///
    /// 1. `Task::new(future, sender.clone())` — 包装 Future，给 Task 一份 Sender 副本
    /// 2. `sender.send(task)` — 将 Arc<Task> 放入队列，执行器会在下一轮 poll 它
    ///
    /// 第一次入队相当于告诉执行器："这个任务初始化了，请给它第一次 poll 的机会。"
    pub fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        let task = Task::new(future, self.sender.clone());
        self.sender
            .send(task)
            .expect("执行器已停止运行，无法提交新任务");
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// block_on：在当前线程上同步运行单个 Future
// ─────────────────────────────────────────────────────────────────────────────

/// 在当前线程上阻塞运行一个 Future，直到它完成，返回其结果。
///
/// 与 `MiniTokio::run()` 不同，`block_on` 可以处理**任意返回类型**的 Future，
/// 不要求 `Output = ()`，也不要求 `Future: Send`（因为不跨线程）。
///
/// # 工作原理
///
/// `block_on` 使用了一个专为它设计的 `ThreadWaker`：
///
/// ```text
///   当前线程                         Reactor 线程（例如计时器）
///       │                                    │
///   future.poll(cx)  ──Pending──→            │
///       │                                    │
///   thread::park()  ← 挂起线程               │
///       │                                    │
///       │                            waker.wake()
///       │                                    │
///       │                         thread::unpark()
///       │                                    │
///   park() 返回 ◄─── 线程被唤醒 ─────────────┘
///       │
///   再次 future.poll(cx)
///       │
///   Poll::Ready(v) → 返回 v
/// ```
///
/// # thread::park / unpark 的竞态安全性
///
/// `unpark()` 会设置一个"令牌"（token）。若 `unpark()` 在 `park()` 之前被调用，
/// 则 `park()` 会立即返回（消费令牌），不会错过唤醒。
/// 这是 `park/unpark` 相比 `Condvar` 的优势：无需额外的 Mutex 保护。
///
/// # 与 tokio::runtime::Handle::block_on 的关系
///
/// tokio 的 `block_on` 原理完全相同，只是 Waker 唤醒的是 tokio 内部的
/// driver 线程（通过 epoll/kqueue），而我们的唤醒的是 thread::park。
pub fn block_on<F: Future>(future: F) -> F::Output {
    // 将 Future 固定在堆上。
    // 注意：不能用 pin_mut! 或栈上 Pin，因为我们需要在循环中持有 &mut future。
    let mut future = Box::pin(future);

    loop {
        // 每次循环都创建新的 ThreadWaker，捕获当前线程（通常是同一个线程）。
        // 在 block_on 的使用场景下，调用线程不会改变，所以这没有问题。
        let waker = make_thread_waker();
        let mut cx = Context::from_waker(&waker);

        match future.as_mut().poll(&mut cx) {
            // Future 完成，返回结果
            Poll::Ready(output) => return output,

            // Future 未完成：
            // - Future 内部已通过 cx.waker().clone() 保存了我们的 ThreadWaker
            // - 挂起当前线程，等待 Reactor 调用 waker.wake() → thread::unpark()
            Poll::Pending => std::thread::park(),
        }
        // unpark() 返回后，继续下一次 poll
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// ThreadWaker：block_on 专用的线程唤醒 Waker
// ─────────────────────────────────────────────────────────────────────────────

/// block_on 专用 Waker 的数据部分：持有目标线程的 handle。
///
/// 通过 Arc 包裹，使 Waker 的 clone 操作只是增加引用计数，
/// 代价极低（只是一个原子操作）。
struct ThreadWaker {
    thread: std::thread::Thread,
}

/// 创建一个唤醒当前线程的 Waker。
fn make_thread_waker() -> Waker {
    let data = Arc::new(ThreadWaker {
        thread: std::thread::current(),
    });
    let ptr = Arc::into_raw(data) as *const ();
    // SAFETY: ptr 来自 Arc::into_raw，THREAD_VTABLE 正确管理所有权
    unsafe { Waker::from_raw(RawWaker::new(ptr, &THREAD_VTABLE)) }
}

/// ThreadWaker 的 vtable（与 task_waker 的 VTABLE 结构完全相同，
/// 只是 wake 操作变成了 thread::unpark() 而不是 sender.send()）。
static THREAD_VTABLE: RawWakerVTable =
    RawWakerVTable::new(tw_clone, tw_wake, tw_wake_by_ref, tw_drop);

unsafe fn tw_clone(ptr: *const ()) -> RawWaker {
    let tw = ManuallyDrop::new(Arc::from_raw(ptr as *const ThreadWaker));
    let cloned = Arc::clone(&*tw);
    RawWaker::new(Arc::into_raw(cloned) as *const (), &THREAD_VTABLE)
}

unsafe fn tw_wake(ptr: *const ()) {
    // 重建 Arc（取回所有权），调用 unpark，然后 drop（引用计数 -1）
    let tw = Arc::from_raw(ptr as *const ThreadWaker);
    tw.thread.unpark();
    // tw 在此 drop
}

unsafe fn tw_wake_by_ref(ptr: *const ()) {
    // 借用，不消费，只 unpark
    let tw = ManuallyDrop::new(Arc::from_raw(ptr as *const ThreadWaker));
    tw.thread.unpark();
}

unsafe fn tw_drop(ptr: *const ()) {
    drop(Arc::from_raw(ptr as *const ThreadWaker));
}

// ─────────────────────────────────────────────────────────────────────────────
// 测试
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn test_block_on_immediate_ready() {
        let result = block_on(async { 42_u32 });
        assert_eq!(result, 42);
    }

    #[test]
    fn test_block_on_with_waker() {
        // 一个需要被 wake 一次才能完成的 Future
        use std::pin::Pin;
        use std::sync::{Arc, Mutex};
        use std::task::Poll;

        struct OnceReady {
            waker_storage: Arc<Mutex<Option<Waker>>>,
            triggered: bool,
        }

        impl Future for OnceReady {
            type Output = u32;

            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u32> {
                if self.triggered {
                    Poll::Ready(99)
                } else {
                    *self.waker_storage.lock().unwrap() = Some(cx.waker().clone());
                    self.triggered = true;
                    Poll::Pending
                }
            }
        }

        let storage: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let storage_clone = Arc::clone(&storage);

        // 在另一个线程中触发 wake
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(10));
            if let Some(w) = storage_clone.lock().unwrap().take() {
                w.wake();
            }
        });

        let result = block_on(OnceReady {
            waker_storage: storage,
            triggered: false,
        });
        assert_eq!(result, 99);
    }

    #[test]
    fn test_spawner_and_run() {
        let counter = Arc::new(AtomicUsize::new(0));
        let (runtime, spawner) = MiniTokio::new();

        for _ in 0..5 {
            let c = Arc::clone(&counter);
            spawner.spawn(async move {
                c.fetch_add(1, Ordering::SeqCst);
            });
        }

        drop(spawner);
        runtime.run();

        assert_eq!(counter.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn test_spawner_clone() {
        let counter = Arc::new(AtomicUsize::new(0));
        let (runtime, spawner) = MiniTokio::new();
        let spawner2 = spawner.clone();

        let c1 = Arc::clone(&counter);
        spawner.spawn(async move {
            c1.fetch_add(1, Ordering::SeqCst);
        });

        let c2 = Arc::clone(&counter);
        spawner2.spawn(async move {
            c2.fetch_add(1, Ordering::SeqCst);
        });

        drop(spawner);
        drop(spawner2);
        runtime.run();

        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }
}
