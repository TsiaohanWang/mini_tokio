//! # Waker（唤醒器）- 异步运行时的"通知"机制
//!
//! Waker 是连接 **Reactor**（事件源，如 I/O、定时器）与
//! **Executor**（执行器）的唯一桥梁。
//!
//! ## 核心思想
//!
//! 当一个 Future 返回 `Poll::Pending` 时，它需要向运行时承诺：
//! "当我可以继续推进时，我会通知你。"
//! 这个"通知机制"就是 Waker。
//!
//! Future 通过 `cx.waker().clone()` 保存一份 Waker，之后在合适的时机
//! 调用 `waker.wake()`，执行器就知道要重新 poll 这个 Future 了。
//!
//! ## 为什么不用 trait object？
//!
//! `std::task::Waker` 内部使用的是 **RawWaker + vtable**（C 风格函数指针表），
//! 而不是 `Box<dyn SomeWakerTrait>`。原因如下：
//!
//! 1. **性能**：避免双重间接（fat pointer = data ptr + vtable ptr）。
//!    RawWaker 将数据指针和 vtable 指针分开存储，布局更紧凑。
//!
//! 2. **引用计数精确控制**：Waker 的 clone/drop 必须精确地增减引用计数。
//!    用 trait object 很难在不增加额外 Box 的情况下做到这一点。
//!    vtable 函数直接操作裸指针，可以手动管理 Arc 的引用计数。
//!
//! 3. **无 `dyn` 开销**：Waker 在 hot path 上频繁被 clone 和 drop，
//!    这些操作需要极低的开销。
//!
//! ## 内存模型
//!
//! 我们的 Waker 数据指针实际上是一个 `Arc<Task>` 的裸指针：
//!
//! ```text
//!   Waker { data: *const (), vtable: &VTABLE }
//!                │
//!                └──→ *const Task  ←──  Arc<Task> 的内部指针
//!                       (Arc 的引用计数由 vtable 函数手动管理)
//! ```
//!
//! 每次 `waker.clone()` → 引用计数 +1
//! 每次 `drop(waker)`   → 引用计数 -1
//! 每次 `waker.wake()`  → 消费 waker（引用计数不变），将 Arc 发入队列
//!
//! ## 完整的唤醒流程
//!
//! ```text
//!   [Delay 内部计时线程]         [Executor 线程]
//!         │                            │
//!         │  time elapsed!             │  task.poll()
//!         │                            │    └─ task_waker(arc.clone())
//!         │                            │         └─ Arc::into_raw → RawWaker
//!         │                            │    └─ future.poll(&mut cx)
//!         │                            │         └─ Delay::poll → Pending
//!         │                            │              └─ saved waker = cx.waker().clone()
//!         │                            │                   └─ clone_raw: Arc count +1
//!         │                            │
//!         │◄── waker stored in Delay ──┘
//!         │
//!   waker.wake()  ← 计时完成
//!         │
//!   wake_raw(ptr)
//!         └─ Arc::from_raw(ptr)   ← 重新"认领"裸指针所有权
//!         └─ sender.send(arc.clone())  ← 将任务发入执行器队列
//!         └─ drop(arc)            ← 原 Arc 引用 -1，队列中的 +1，净变 0
//!
//!   [Executor 收到任务，重新 poll，Future 返回 Ready]
//! ```

use std::mem::ManuallyDrop;
use std::sync::Arc;
use std::task::{RawWaker, RawWakerVTable, Waker};

use crate::task::Task;

// ─────────────────────────────────────────────────────────────────────────────
// 公共接口
// ─────────────────────────────────────────────────────────────────────────────

/// 从 `Arc<Task>` 创建一个标准库的 `Waker`。
///
/// 这是整个 Waker 机制的入口点。执行器在每次 poll 任务前调用此函数。
///
/// # 所有权转移
///
/// `Arc::into_raw(task)` 将 Arc "转换"为裸指针：
/// - Arc 本身消失（不触发 Drop）
/// - 引用计数**不变**（我们把计数的"所有权"委托给了 RawWaker）
/// - vtable 中的 `drop_raw` 函数负责最终归还这个所有权
///
/// 这意味着调用 `task_waker(arc)` 之后，那个特定的 Arc 引用
/// "活在" Waker 里，直到 Waker 被 drop 或 wake 消费。
pub fn task_waker(task: Arc<Task>) -> Waker {
    let ptr = Arc::into_raw(task) as *const ();
    // SAFETY:
    // - ptr 来自 Arc::into_raw，是有效的 Arc<Task> 裸指针
    // - VTABLE 正确实现了 clone/wake/wake_by_ref/drop 语义
    // - 所有权已通过 into_raw 转移给 RawWaker
    unsafe { Waker::from_raw(RawWaker::new(ptr, &VTABLE)) }
}

// ─────────────────────────────────────────────────────────────────────────────
// Vtable（虚函数表）
// ─────────────────────────────────────────────────────────────────────────────

/// Waker 的操作表。
///
/// `RawWakerVTable::new(clone, wake, wake_by_ref, drop)` 的四个参数
/// 对应 Waker 生命周期中的四种操作，每种操作都有精确的所有权语义：
///
/// | 函数          | 接收所有权？ | 作用                        |
/// |--------------|------------|----------------------------|
/// | clone        | 否（借用）  | 增加引用计数，返回新 RawWaker  |
/// | wake         | 是（消费）  | 调度任务，减少引用计数         |
/// | wake_by_ref  | 否（借用）  | 调度任务，不改变引用计数       |
/// | drop         | 是（消费）  | 减少引用计数                  |
static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_raw, wake_raw, wake_by_ref_raw, drop_raw);

// ─────────────────────────────────────────────────────────────────────────────
// Vtable 函数实现
// ─────────────────────────────────────────────────────────────────────────────

/// **Clone**：克隆 Waker，即对底层 `Arc<Task>` 执行一次 clone（引用计数 +1）。
///
/// # 所有权规则
///
/// - 调用者**不转移**裸指针的所有权给我们（我们只是"借用"它）
/// - 我们必须返回一个新的 RawWaker，它拥有新克隆出的引用计数
/// - 原始指针对应的引用计数必须**保持不变**
///
/// 使用 `ManuallyDrop` 来"借用" Arc 而不触发其 Drop：
/// `ManuallyDrop<Arc<T>>` 实现了 `Deref<Target = Arc<T>>`，
/// 所以我们可以调用 `Arc::clone(&*arc)` 而不会 drop 原始 Arc。
unsafe fn clone_raw(ptr: *const ()) -> RawWaker {
    // ManuallyDrop 包裹：让我们安全地"借用"这个 Arc，不触发 Drop
    // 这等同于 std::mem::forget(arc) 但更明确
    let task = ManuallyDrop::new(Arc::from_raw(ptr as *const Task));

    // 克隆 Arc（引用计数 +1）
    let cloned = Arc::clone(&*task);

    // 将新克隆的 Arc 转换为裸指针（转移所有权给新 RawWaker）
    RawWaker::new(Arc::into_raw(cloned) as *const (), &VTABLE)
}

/// **Wake**（消费版）：唤醒任务，同时**消费** Waker（引用计数维持不变）。
///
/// # 所有权规则
///
/// - 调用者将裸指针的所有权**转移**给我们（我们拥有这个引用计数）
/// - 我们将 Arc clone 一份发送到执行器队列（引用计数 +1）
/// - 原始 Arc 在函数末尾被 drop（引用计数 -1）
/// - 净效果：队列中新增了一个引用，原有引用被消费，引用计数不变
///
/// # 为什么不直接 send(arc) 而要 clone？
///
/// `task.sender.send(...)` 需要访问 `task` 字段。如果我们直接
/// `sender.send(arc)` 移动了 arc，就无法再访问 arc.sender。
/// 先克隆再发送是最清晰的做法。
/// （也可以先取出 sender 的克隆再发送原 Arc，两种方式等价）
unsafe fn wake_raw(ptr: *const ()) {
    // 重建 Arc，取回裸指针的所有权
    let task = Arc::from_raw(ptr as *const Task);

    // 克隆一份发送到执行器队列（将任务标记为"需要被 poll"）
    // 注意：即使 send 失败（执行器已关闭），我们也忽略错误，
    // 因为这意味着执行器已经不需要这个任务了。
    let _ = task.sender.send(Arc::clone(&task));

    // task（原始 Arc）在此处 drop（引用计数 -1）
    // 与上面 clone 的 +1 抵消
}

/// **WakeByRef**（借用版）：唤醒任务，但**不消费** Waker（引用计数 +1 后发送）。
///
/// # 所有权规则
///
/// - 调用者**不转移**裸指针的所有权（我们只是"借用"它）
/// - 我们必须 clone 一个新 Arc 来发送（否则原 Waker 就失效了）
/// - 原始裸指针对应的引用计数**保持不变**
///
/// 与 `wake_raw` 的区别：
/// - `wake()` 消费 Waker：调用后 Waker 不再有效，引用计数 -1 + 发送 +1 = 净 0
/// - `wake_by_ref()` 不消费：Waker 仍然有效，发送 clone +1，总计 +1
unsafe fn wake_by_ref_raw(ptr: *const ()) {
    // ManuallyDrop 借用，不触发 Drop
    let task = ManuallyDrop::new(Arc::from_raw(ptr as *const Task));

    // 必须 clone 后发送（不能"移动"这个 Arc，它不属于我们）
    let _ = task.sender.send(Arc::clone(&*task));
}

/// **Drop**：丢弃 Waker，减少底层 `Arc<Task>` 的引用计数。
///
/// # 所有权规则
///
/// - 调用者将裸指针的所有权**转移**给我们
/// - 我们重建 Arc 然后立即 drop 它（引用计数 -1）
/// - 若引用计数降为 0，`Task` 被自动释放
unsafe fn drop_raw(ptr: *const ()) {
    // Arc::from_raw 重建 Arc，立即 drop → 引用计数 -1
    drop(Arc::from_raw(ptr as *const Task));
}

// ─────────────────────────────────────────────────────────────────────────────
// 测试
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn make_test_task() -> Arc<Task> {
        let (sender, _receiver) = mpsc::sync_channel(1);
        Task::new(async {}, sender)
    }

    #[test]
    fn test_waker_clone_increments_refcount() {
        let task = make_test_task();
        assert_eq!(Arc::strong_count(&task), 1);

        let waker = task_waker(Arc::clone(&task));
        assert_eq!(Arc::strong_count(&task), 2); // 原始 arc + waker 内部

        let waker2 = waker.clone();
        assert_eq!(Arc::strong_count(&task), 3); // + clone

        drop(waker);
        assert_eq!(Arc::strong_count(&task), 2);

        drop(waker2);
        assert_eq!(Arc::strong_count(&task), 1);
    }

    #[test]
    fn test_waker_wake_by_ref_doesnt_consume() {
        let (sender, receiver) = mpsc::sync_channel::<Arc<Task>>(10);

        let task = Task::new(async {}, sender);
        let waker = task_waker(Arc::clone(&task));

        // wake_by_ref 不消费 waker，waker 应该仍然有效
        waker.wake_by_ref();
        waker.wake_by_ref();

        // 应该有 2 个任务被发送到队列
        assert!(receiver.try_recv().is_ok());
        assert!(receiver.try_recv().is_ok());
        assert!(receiver.try_recv().is_err()); // 没有更多了

        // waker 仍然有效（没有被消费）
        drop(waker);
    }

    #[test]
    fn test_waker_wake_consumes() {
        let (sender, receiver) = mpsc::sync_channel::<Arc<Task>>(10);
        let task = Task::new(async {}, sender);
        let waker = task_waker(Arc::clone(&task));

        waker.wake(); // 消费 waker

        // 应该有 1 个任务被发送
        assert!(receiver.try_recv().is_ok());
        assert!(receiver.try_recv().is_err());
    }
}
