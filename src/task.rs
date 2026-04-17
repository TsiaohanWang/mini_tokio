//! # Task（任务）- 异步工作单元
//!
//! Task 是对一个 Future 的包装，赋予它在运行时中被调度和驱动的能力。
//!
//! ## 为什么需要 Task？
//!
//! 单纯的 Future 只是一个"惰性计算描述"，它不会自己执行。
//! 我们需要一个"容器"来：
//!   1. 存储 Future（保持 Pin 语义）
//!   2. 记住如何将自己重新放入执行队列（存储 Sender）
//!   3. 支持多方共享（Arc）
//!
//! ## 生命周期
//!
//! ```text
//!                    Arc<Task>
//!                  ┌──────────┐
//!   executor ──────►  future  │
//!   channel       │  sender  │◄────── waker（唤醒时 clone Arc）
//!                  └──────────┘
//!
//!   Future::poll → Ready  → Task 完成，future = None，Arc 引用归零，Task 被释放
//!   Future::poll → Pending → 等待 Waker 调用，将 Arc<Task> 重新发送到队列
//! ```

use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

// ─────────────────────────────────────────────────────────────────────────────
// 类型别名
// ─────────────────────────────────────────────────────────────────────────────

/// 类型擦除的已装箱已固定 Future（输出为 `()`）
///
/// - `Pin<Box<...>>`：将 Future 固定在堆上，保证其内存地址不变。
///   这是必须的，因为 async 状态机内部可能包含跨 `.await` 点的自引用。
///
/// - `dyn Future<Output = ()>`：类型擦除，使不同类型的 Future 能存入同一个容器。
///   代价是一次堆分配 + 一次虚函数调用，但这对于任务调度完全可以接受。
///
/// - `+ Send`：Future 必须可以安全地跨线程发送。
///   这是多线程执行器的必要条件（tokio 的多线程 RT 也要求此约束）。
///
/// - `+ 'static`：Future 的生命周期必须是静态的，即它不能持有任何借用。
///   因为任务可能活得比创建它的作用域更久。
pub type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

// ─────────────────────────────────────────────────────────────────────────────
// Task 结构体
// ─────────────────────────────────────────────────────────────────────────────

/// 单个异步任务
///
/// **始终通过 `Arc<Task>` 使用**，原因是多方需要同时持有它：
/// - 执行器的任务队列持有一个引用
/// - 存储在 Future 内部的 `Waker` 持有一个引用（通过 `waker.rs` 实现）
///
/// 当所有引用都归零时，Task 被自动释放（包括其内部的 `sender`），
/// 这会正确地减少 Channel 的 Sender 计数，最终让 `executor.run()` 可以退出。
pub struct Task {
    /// 被驱动的 Future。
    ///
    /// 使用 `Mutex<Option<BoxFuture>>` 是出于以下考虑：
    ///
    /// - **`Mutex`**：提供内部可变性，允许在持有 `Arc<Task>` 的情况下修改 Future。
    ///   在多线程执行器中，不同线程可能持有同一个 Arc<Task>（一个在队列中，
    ///   一个在 Waker 中），Mutex 保证了对 future 字段的互斥访问。
    ///
    /// - **`Option`**：用作完成标志。Future 完成（返回 `Poll::Ready`）后，
    ///   我们将其 `take()` 出来并丢弃，Option 变为 `None`。
    ///   若之后有重复的 `wake()` 调用（spurious wakeup），`poll()` 看到 `None`
    ///   会直接跳过，不会 panic 或 UB。这与 tokio 的处理方式一致。
    pub(crate) future: Mutex<Option<BoxFuture>>,

    /// 执行器任务队列的发送端（Sender）的克隆。
    ///
    /// Waker 被触发时，通过这个 Sender 将 `Arc<Task>` 重新发送到执行器队列，
    /// 让执行器在下一轮循环中再次 poll 这个 Future。
    ///
    /// 这是 "wake = 重新入队" 模式的核心。
    pub(crate) sender: SyncSender<Arc<Task>>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Task 实现
// ─────────────────────────────────────────────────────────────────────────────

impl Task {
    /// 创建一个新任务，将 Future 包装进 `Arc<Task>`。
    ///
    /// # 参数
    ///
    /// - `future`：要执行的异步任务，必须是 `Send + 'static`
    /// - `sender`：执行器的队列发送端，用于 Waker 重新调度
    ///
    /// # 返回
    ///
    /// 返回 `Arc<Task>`，调用者通常会立刻将其发送到执行器队列。
    pub fn new(
        future: impl Future<Output = ()> + Send + 'static,
        sender: SyncSender<Arc<Task>>,
    ) -> Arc<Task> {
        Arc::new(Task {
            future: Mutex::new(Some(Box::pin(future))),
            sender,
        })
    }

    /// 对内部 Future 执行一次 `poll`。
    ///
    /// 这是驱动异步任务前进的核心操作。执行器在每次从队列取出任务时都会调用它。
    ///
    /// # 执行流程
    ///
    /// ```text
    ///   task.poll()
    ///       │
    ///       ├─ 创建 Waker（绑定到此 Arc<Task>）
    ///       ├─ 构造 Context（携带 Waker）
    ///       ├─ 取出内部 Future
    ///       │
    ///       ├─ future.poll(&mut cx)
    ///       │       │
    ///       │       ├─ Poll::Ready(()) ──→ 丢弃 Future（置 None），任务完成
    ///       │       │
    ///       │       └─ Poll::Pending   ──→ Future 内部已保存 Waker
    ///       │                              放回 Option<BoxFuture>
    ///       │                              等待 waker.wake() 重新调度
    ///       │
    ///       └─ 返回
    /// ```
    ///
    /// # 关于 Arc 引用计数
    ///
    /// 调用此函数时，执行器持有一个 `Arc<Task>`（从队列中 recv 得到）。
    /// `task_waker()` 会再 clone 一个 Arc 给 Waker。
    /// 若 Future 内部保存了 Waker（例如 `Delay` 保存到 `SharedState`），
    /// 则此 Arc 的引用计数 >= 2（执行器 1 + Waker 1+）。
    pub fn poll(self: &Arc<Self>) {
        use crate::waker::task_waker;

        // 1. 为当前任务创建一个 Waker。
        //    Waker 内部持有一个 Arc<Task> 的克隆（引用计数 +1）。
        //    当 waker.wake() 被调用时，它会将 Arc<Task> 重新发到队列。
        let waker = task_waker(Arc::clone(self));

        // 2. Context 是 Waker 的"包装盒"，通过 &mut Context 传递给 Future。
        //    Future 调用 cx.waker().clone() 来保存 Waker。
        let mut cx = Context::from_waker(&waker);

        // 3. 锁定 future 字段并尝试 poll
        let mut future_slot = self.future.lock().expect("任务 future 字段的互斥锁已被中毒");

        // 4. take() 将 Option<BoxFuture> 中的 Future 取出（置为 None）。
        //    这样做的好处：在 poll 期间，future 字段是 None，
        //    即使有并发的 wake 调用，也不会有第二个线程同时 poll 同一个 future。
        if let Some(mut future) = future_slot.take() {
            match future.as_mut().poll(&mut cx) {
                Poll::Ready(()) => {
                    // Future 已完成。
                    // 不将其放回 Option（保持 None）。
                    // 当执行器的 Arc<Task> 在此 poll() 调用结束后被 drop，
                    // 且所有 Waker 也 drop 后，Arc 引用计数降为 0，
                    // Task 被释放，其内部的 `sender` 也被 drop，
                    // Channel 的 Sender 计数减少。
                }
                Poll::Pending => {
                    // Future 尚未完成，放回 Option，等待下次 wake。
                    // 此时 Future 内部已经通过 cx.waker().clone() 保存了 Waker，
                    // 它会在合适时机调用 wake() 重新触发调度。
                    *future_slot = Some(future);
                }
            }
        }
        // 若 future_slot 已经是 None（重复 wake 导致的 spurious poll），
        // 直接什么都不做，安全地忽略。
    }
}
