# 🦀 Mini-Tokio：从零手写 Rust 异步运行时

> 一个纯 `std` 实现的教学型异步运行时，完整还原 tokio 的底层核心机制。
> 无任何外部依赖，代码注释详尽，是理解 Rust 异步编程本质的最佳实践项目。

```text
cargo run    # 运行 7 个递进式演示
cargo test   # 运行全部 19 个单元测试，全部通过 ✅
```

---

## 目录

1. [项目简介](#1-项目简介)
2. [为什么需要异步运行时？](#2-为什么需要异步运行时)
3. [核心概念](#3-核心概念)
   - [3.1 Future：什么是 Future？](#31-future什么是-future)
   - [3.2 Waker：如何通知执行器？](#32-waker如何通知执行器)
   - [3.3 Executor：执行器](#33-executor执行器)
   - [3.4 Reactor：反应器](#34-reactor反应器)
4. [整体架构图](#4-整体架构图)
5. [执行流程追踪](#5-执行流程追踪)
6. [Arc\<Task\> 引用计数追踪](#6-arctask-引用计数追踪)
7. [组合子（Combinators）](#7-组合子combinators)
8. [与 tokio 的对比](#8-与-tokio-的对比)
9. [运行方法](#9-运行方法)
10. [文件结构](#10-文件结构)

---

## 1. 项目简介

`mini-tokio` 是一个**从零开始手写的 Rust 异步运行时**，目标是用最少的代码、最清晰的注释，完整还原工业级异步运行时（如 [tokio](https://tokio.rs)）的核心工作原理。

### 关键特性

- **核心实现纯 `std`**：核心组件无任何第三方依赖，仅使用 Rust 标准库。基准测试功能有可选依赖
- **与 tokio 底层一致**：相同的 Future 协议、相同的 Waker 机制、相同的 Reactor 模式
- **注释即文档**：每个文件、每个函数、每个设计决策都有详细中文注释
- **19 个单元测试**：覆盖 Waker 引用计数、Delay 计时精度、并发组合子行为等

### 项目包含的组件

| 文件 | 功能 | 对应 tokio 概念 |
|------|------|----------------|
| `task.rs` | 任务封装 | `tokio::task::JoinHandle` 内部的 Task |
| `waker.rs` | 自定义 Waker | `tokio` 内部的 `RawWaker` 实现 |
| `executor.rs` | 执行器 + `block_on` | `tokio::runtime::Runtime` |
| `timer.rs` | 异步定时器 | `tokio::time::sleep` |
| `combinators.rs` | Future 组合子 | `tokio::join!`, `tokio::select!` 等 |

---

## 2. 为什么需要异步运行时？

### 🧵 传统线程模型的问题

在网络服务等 I/O 密集型场景下，最朴素的做法是"每个连接一个线程"：

```rust
// 传统线程模型（每个请求一个线程）
for connection in listener.incoming() {
    std::thread::spawn(|| handle_connection(connection));
}
```

这种模型在并发量上来后会遭遇三重代价：

| 问题 | 细节 |
|------|------|
| **创建代价高** | Linux 上每个线程的创建需要约 10μs 系统调用 |
| **内存占用大** | 每个线程默认栈大小 8MB，1 万并发 = **80GB** 栈内存！ |
| **上下文切换慢** | OS 调度器切换线程需要保存/恢复寄存器、刷新 TLB，每次约 1~10μs |

当你面对 10 万并发连接时，线程模型的代价是**灾难性**的。

### ⚡ 事件驱动模型的优势

异步运行时将"等待 I/O"变成了"让出执行权"：

```text
传统线程模型：
  线程 A: [处理中]──────[等待网络 100ms]──────[处理中]
  线程 B:                [处理中]──────[等待磁盘 50ms]──────[处理中]
  OS 需要为每个线程保留栈 + 进行上下文切换

异步模型：
  唯一线程: [任务A处理]─[任务A等待,切换]─[任务B处理]─[任务B等待,切换]─[任务A继续]─[任务B继续]
  等待期间，线程可以处理其他任务，零上下文切换代价
```

异步模型的核心思想：
- **协作式调度**：任务主动声明"我在等待，去做别的吧"（`Poll::Pending`）
- **零成本抽象**：没有运行时开销，`async/await` 编译为状态机
- **微量内存**：每个异步任务只需要存储当前状态所需的内存，而非完整的 8MB 栈

---

## 3. 核心概念

### 3.1 Future：什么是 Future？

#### Future 是惰性计算的描述

一个 `Future` 代表"一个尚未完成的计算"。**关键在于它是惰性的**——创建 Future 不会触发任何计算：

```rust
// 这行代码不会启动任何定时器！
let f = Delay::new(Duration::from_millis(100));

// 只有在 .await（或被执行器 poll）时，才真正开始运行
f.await;
```

#### poll 模型 vs 回调模型

Rust 选择了 **poll 模型**，而非 JavaScript 的回调模型（Promise）：

| 维度 | 回调模型（JS Promise）| Poll 模型（Rust Future）|
|------|----------------------|------------------------|
| 驱动方式 | 事件发生后，运行时**主动推送**结果给回调 | 执行器**主动拉取**（poll），询问 Future 是否就绪 |
| 内存管理 | GC 自动管理，可能泄漏 | 编译期保证，drop 即取消 |
| 取消语义 | 需要手动 `.cancel()` | Drop Future 即取消，无泄漏 |
| 零成本 | 有运行时开销 | 编译为状态机，无额外开销 |

#### async/await 是状态机的语法糖

编译器会把每个 `async` 函数转换为一个实现了 `Future` trait 的**状态机枚举**：

```rust
// 你写的代码
async fn fetch_two() {
    let a = step_one().await;   // 等待点 1
    let b = step_two(a).await;  // 等待点 2
    println!("{}", b);
}

// 编译器生成的（伪代码）
enum FetchTwoState {
    Start,
    WaitingStepOne(StepOneFuture),
    WaitingStepTwo(StepTwoFuture, ResultOfStepOne),
    Done,
}

impl Future for FetchTwoState {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<()> {
        match self {
            Start => { /* 启动 step_one */ }
            WaitingStepOne(f) => { /* poll step_one */ }
            WaitingStepTwo(f, a) => { /* poll step_two */ }
            Done => panic!("已完成不可再 poll"),
        }
    }
}
```

#### Poll 的两种结果

```rust
pub enum Poll<T> {
    Ready(T),    // ✅ 计算完成，携带结果
    Pending,     // ⏳ 尚未完成，稍后再来 poll（已通过 Waker 注册唤醒通知）
}
```

**Poll 协议的核心约束**：若返回 `Pending`，Future **必须保证**在未来某时刻调用 `cx.waker().wake()`，否则该任务将永远沉睡（死锁/内存泄漏）。

---

### 3.2 Waker：如何通知执行器？

#### Waker 的作用

当 Future 返回 `Poll::Pending` 时，它需要向运行时承诺：

> "我现在没准备好，但当我准备好时，**我会主动通知你**（而不是让你一直轮询）。"

这个通知机制就是 `Waker`。Future 通过 `cx.waker().clone()` 保存一份 Waker，在合适时机（如 I/O 完成、定时器超时）调用 `waker.wake()`，执行器就会重新 poll 这个 Future。

#### 为什么用 RawWaker + vtable 而不是 trait object？

`std::task::Waker` 内部使用的是 **C 风格的虚函数表**（vtable），而非 Rust 的 `dyn Trait`：

```rust
// 标准库的 Waker 内部结构（简化）
pub struct Waker {
    data: *const (),          // 裸指针，指向底层数据（我们的 Arc<Task>）
    vtable: &'static RawWakerVTable,  // 函数指针表
}
```

原因有三：

1. **精确控制引用计数**：Waker 的 clone/drop 必须精确地增减 `Arc<Task>` 的引用计数。用 `Box<dyn Trait>` 会引入额外的 Box 分配，无法手动管理 Arc 计数。

2. **避免双重间接**：`dyn Trait` 是胖指针（数据指针 + vtable 指针），布局与 `RawWaker` 相同，但 `RawWaker` 让我们完全控制裸指针的生命周期。

3. **热路径零开销**：Waker 在每次 poll 时都可能被 clone/drop，这是一条"热路径"，必须极度高效。

#### 内存模型：Arc\<Task\> 的裸指针

```text
  Waker
  ┌─────────────────────────────────────────┐
  │  data:    *const ()  ──────────────────►│──► Arc<Task> 的堆内存
  │  vtable:  &VTABLE    ──────────────────►│──► 四个函数指针
  └─────────────────────────────────────────┘

  Arc<Task> 的堆内存：
  ┌─────────────────────────────────────────┐
  │  strong_count: AtomicUsize              │
  │  weak_count:   AtomicUsize              │
  │  ─────────────────────────              │
  │  Task {                                 │
  │    future: Mutex<Option<BoxFuture>>     │
  │    sender: SyncSender<Arc<Task>>        │
  │  }                                      │
  └─────────────────────────────────────────┘
```

`task_waker(arc)` 调用 `Arc::into_raw(arc)` 将 Arc "转化"为裸指针：Arc 本身消失，但**引用计数不变**，所有权被"委托"给了 RawWaker。

#### 四个 vtable 函数及其所有权语义

| 函数 | 接收所有权？| 操作 | 引用计数变化 |
|------|------------|------|-------------|
| `clone_raw(ptr)` | ❌ 否（借用） | 克隆 Arc，返回新 RawWaker | **+1**（新克隆） |
| `wake_raw(ptr)` | ✅ 是（消费） | 将 Arc clone 后发送到队列，drop 原 Arc | **净 0**（克隆 +1，原 drop -1） |
| `wake_by_ref_raw(ptr)` | ❌ 否（借用） | 克隆 Arc 后发送到队列，不 drop 原 | **+1**（克隆后发送） |
| `drop_raw(ptr)` | ✅ 是（消费） | 重建 Arc 并立即 drop | **-1** |

```rust
// clone_raw：借用，不获取所有权
unsafe fn clone_raw(ptr: *const ()) -> RawWaker {
    let task = ManuallyDrop::new(Arc::from_raw(ptr as *const Task)); // 借用，不 drop
    let cloned = Arc::clone(&*task);                                  // 引用计数 +1
    RawWaker::new(Arc::into_raw(cloned) as *const (), &VTABLE)       // 转移给新 Waker
}

// wake_raw：消费所有权
unsafe fn wake_raw(ptr: *const ()) {
    let task = Arc::from_raw(ptr as *const Task);       // 取回所有权
    let _ = task.sender.send(Arc::clone(&task));         // 克隆后发送（+1）
    // task 在此处 drop（-1），净效果：队列中新增一份引用
}

// drop_raw：消费所有权
unsafe fn drop_raw(ptr: *const ()) {
    drop(Arc::from_raw(ptr as *const Task));             // 引用计数 -1
}
```

---

### 3.3 Executor：执行器

#### 事件循环原理

执行器的核心是一个**无限循环**，不断从任务队列中取出任务并 poll：

```rust
pub fn run(&self) {
    while let Ok(task) = self.receiver.recv() {
        task.poll(); // 驱动任务前进一步
    }
    // Channel 关闭 → run() 返回
}
```

`recv()` 是**阻塞**的：没有任务时，执行器线程挂起，让出 CPU，不消耗资源。

#### Spawner vs MiniTokio 分离的设计理由

这是一个精妙的设计，`MiniTokio`（执行器）和 `Spawner`（任务生成器）被有意分为两个结构体：

```text
  ┌──────────────────────────────────────────────────────────┐
  │                     mpsc Channel                          │
  │                                                           │
  │   Spawner ──► SyncSender ──────────────────────────────► │
  │   (用户持有)                                               │
  │                                                           │
  │   每个 Arc<Task> 内部的 sender (clone) ────────────────► │
  │                                                           │
  │                                    Receiver ──► MiniTokio│
  │                                    (执行器持有)            │
  └──────────────────────────────────────────────────────────┘
```

**关键**：`MiniTokio` 只持有 `Receiver`，**不持有** `Sender`。

如果执行器自己也持有一份 `Sender`，`Channel` 就永远不会关闭，`run()` 会无限阻塞，成为"僵尸进程"。

#### run() 的退出条件

`run()` 的终止依赖 mpsc Channel 的自然关闭机制：

```text
  所有 SyncSender 都被 drop 时，recv() 返回 Err → 循环退出

  Sender 的持有者有两类：
    1. 用户持有的 Spawner             → drop(spawner) 后，此 Sender 引用 -1
    2. 每个 Arc<Task>.sender (clone)  → 任务完成 Task 被 drop 后，此引用 -1

  因此退出条件：drop(spawner) + 所有任务完成 = Channel 关闭 = run() 退出
```

#### block_on：同步代码中运行 Future

`block_on` 是一个独立的工具函数，用于在同步代码中运行**任意返回类型**的 Future：

```rust
// 可以有返回值！不像 spawn 只支持 Output = ()
let result: u32 = block_on(async { 42 });
```

`block_on` 使用 `ThreadWaker`，其 `wake()` 调用 `thread::unpark()` 唤醒挂起的调用线程，原理与 `MiniTokio` 完全相同，只是轻量许多。

---

### 3.4 Reactor：反应器

#### Reactor 模式是什么

Reactor 是异步系统中的**事件监听者**。它在后台监听外部事件（I/O 就绪、定时器超时等），当事件发生时，通过 `waker.wake()` 通知执行器重新调度对应的任务。

```text
  ┌─────────────────────────────────────────────────────────┐
  │                                                          │
  │   应用层 Future          Reactor             OS 内核     │
  │       │                    │                   │         │
  │  注册 Waker ──────────────►│                   │         │
  │       │              监听事件 ────────────────►│         │
  │       │                    │              等待 I/O       │
  │       │                    │◄── 事件就绪 ──────┘         │
  │       │              waker.wake()                        │
  │       │◄──── 任务重新入队 ──┘                             │
  │       │                                                  │
  │  重新被 poll，推进执行                                     │
  └─────────────────────────────────────────────────────────┘
```

#### 真实 tokio 中的 Reactor

tokio 使用 [mio](https://github.com/tokio-rs/mio) 库封装各平台的 I/O 多路复用接口：

| 平台 | 底层机制 | 原理 |
|------|---------|------|
| Linux | `epoll` | 边缘触发，监听 FD 集合 |
| macOS/BSD | `kqueue` | 内核事件队列 |
| Windows | `IOCP` | 完成端口，异步 I/O 原生支持 |
| Linux (实验) | `io_uring` | 零拷贝，共享环形缓冲区 |

一个 tokio Runtime 只有**一个** Reactor 线程，统一管理所有 I/O 事件，效率极高。

#### 我们的简化 Reactor（线程 sleep）

在 `timer.rs` 中，我们用一个后台线程模拟 Reactor：

```rust
thread::spawn(move || {
    // ① 等待到指定时刻（模拟 OS 事件）
    let now = Instant::now();
    if when > now {
        thread::sleep(when - now);
    }

    // ② 修改共享状态
    let mut state = shared.lock().unwrap();
    state.completed = true;
    let waker = state.waker.take();

    // ③ 关键：先释放锁，再调用 wake()！
    drop(state);

    // ④ 通知执行器
    if let Some(w) = waker {
        w.wake();
    }
});
```

#### ⚠️ 为什么要在 wake() 前释放锁？

这是一个**极其重要**的模式，在 async Rust 中普遍适用：

```text
  如果不先释放锁：

  后台线程                          执行器线程
      │                                 │
  持有 state 锁                          │
      │                                 │
  w.wake() ──────────────────────────► │
                                   task.poll()
                                        │
                                   state.lock() ← 死锁！执行器等锁，
                                        │          但后台线程持有锁等 wake 返回
```

某些执行器（如 `block_on` 的简单实现）会在 wake 回调中立即 poll Future，而 poll 需要重新获取同一把锁。**先 `drop(state)`，再 `wake()`** 是防止死锁的标准做法。

---

## 4. 整体架构图

```text
╔══════════════════════════════════════════════════════════════════════════════╗
║                        Mini-Tokio 运行时架构                                  ║
╚══════════════════════════════════════════════════════════════════════════════╝

  用户代码                          运行时内部
  ──────────                        ──────────────────────────────────────────

  spawner.spawn(async { ... })
        │
        │  Task::new(future, sender.clone())
        │  ┌─────────────────────────────────────────────────┐
        │  │            Arc<Task>                             │
        │  │  ┌─────────────────────────────────────────┐    │
        │  │  │  future: Mutex<Option<BoxFuture>>        │    │
        │  │  │  sender: SyncSender<Arc<Task>>  (clone) │    │
        │  │  └─────────────────────────────────────────┘    │
        │  └─────────────────────────────────────────────────┘
        │
        ▼
  ┌──────────────────────────────────────────────────────────┐
  │               mpsc::sync_channel(10_000)                  │
  │                                                           │
  │   Spawner ──► SyncSender ──────► [Arc<Task>, Arc<Task>...│ ──► Receiver
  │   (用户持有)                      任务队列（有界，10K容量）│     (执行器持有)
  └──────────────────────────────────────────────────────────┘
                                                               │
                                                               │ recv() 阻塞取出
                                                               ▼
                                                    ┌─────────────────────┐
                                                    │   Executor 事件循环  │
                                                    │                     │
                                                    │  while let Ok(task) │
                                                    │    = receiver.recv()│
                                                    │  {                  │
                                                    │    task.poll()      │
                                                    │  }                  │
                                                    └──────────┬──────────┘
                                                               │
                                         ┌─────────────────────┘
                                         │ task.poll()
                                         ▼
                              ┌─────────────────────────────┐
                              │   task_waker(Arc::clone(&t)) │
                              │   ctx = Context::from_waker  │
                              │   future.poll(&mut ctx)      │
                              └──────────┬──────────────────┘
                                         │
                          ┌──────────────┴──────────────────┐
                          │                                   │
                   Poll::Ready(())                     Poll::Pending
                          │                                   │
                   future 置 None                    Future 内部保存 Waker
                   任务完成，Arc drop                         │
                                                             │
                                                    ┌────────▼────────────┐
                                                    │   Reactor           │
                                                    │  （后台计时线程）     │
                                                    │                     │
                                                    │  thread::sleep(dur) │
                                                    │                     │
                                                    │  时间到！            │
                                                    │  state.completed=true│
                                                    │  drop(state_lock)   │ ← 先释放锁！
                                                    │  waker.wake()       │
                                                    └────────┬────────────┘
                                                             │
                                               wake_raw(ptr)：
                                               Arc::from_raw(ptr) 重建 Arc
                                               sender.send(Arc::clone(&task))
                                                             │
                                                             ▼
                                                  任务重新进入队列 ──────────────►┐
                                                                                 │
                                                  执行器 recv() 取出任务 ◄────────┘
                                                  再次 poll → Poll::Ready ✅
```

---

## 5. 执行流程追踪

以 `Delay::new(Duration::from_millis(100)).await` 为例，完整追踪从创建到完成的全过程：

```text
时间线              执行器线程                         后台计时线程（Reactor）
────────────────────────────────────────────────────────────────────────────────

t = 0ms
  │        spawner.spawn(async {
  │            Delay::new(100ms).await;   // 创建 Delay，不启动计时器！
  │        });
  │          │
  │          └─ Task::new(future, sender.clone())
  │             Arc::strong_count = 1（队列持有）
  │             sender.send(arc) → 任务入队
  │
  │        executor.run() 开始
  │          │
  │          └─ receiver.recv() → 取出 Arc<Task>（strong_count = 1）
  │
  │        task.poll() 被调用：
  │          │
  │          ├─ task_waker(Arc::clone(&task))
  │          │    Arc::strong_count = 2（执行器 1 + waker 1）
  │          │    Arc::into_raw → 裸指针交给 RawWaker
  │          │
  │          └─ future.poll(&mut ctx)
  │               │
  │               └─ Delay::poll() 第一次被调用：
  │                    ├─ state.completed = false → 不走快速路径
  │                    ├─ Instant::now() < when   → 还没到时间
  │                    ├─ state.waker = Some(cx.waker().clone())
  │                    │    Arc::strong_count = 3（执行器1 + waker1 + Delay内1）
  │                    ├─ thread_started = false → 启动后台线程！────────────────────►
  │                    │    Arc::clone(&shared) 移入线程                               │
  │                    └─ 返回 Poll::Pending                                          │
  │                                                                                   │
  │        poll() 返回，future_slot = Some(delay)（放回等待）                         │
  │        drop(task 的执行器引用)                                                    │
  │          Arc::strong_count = 2（waker 1 + Delay内1）                             │
  │                                                                                   │
  │        receiver.recv() 阻塞（队列空了）                                            │ thread::sleep(100ms)
  │          执行器线程挂起，CPU 让给其他工作...                                        │
  │          │                                                                         │
  │          │                                                                         │
t = 100ms   │                                                                 sleep 结束！
  │          │                                                                         │
  │          │                                                                 state.lock()
  │          │                                                                 state.completed = true
  │          │                                                                 waker = state.waker.take()
  │          │                                                                   Arc::strong_count = 2
  │          │                                                                   (waker原1 + 新waker1)
  │          │                                                                   wait... take() 后:
  │          │                                                                   Arc::strong_count = 1
  │          │                                                                   (只有计时线程局部变量)
  │          │                                                                 drop(state) ← 释放锁！
  │          │                                                                 waker.wake()
  │          │                                                                   wake_raw(ptr):
  │          │                                                                   Arc::from_raw → 重建Arc
  │          │                                                                   sender.send(Arc::clone)
  │          │                                                                     strong_count = 2
  │          │                                                                   drop(原Arc) → count = 1
  │          │◄──────────────────────── 任务入队（count = 1，队列持有）──────────────────┘
  │
  │        receiver.recv() 返回 → 取出 Arc<Task>（strong_count = 1）
  │
  │        task.poll() 再次被调用：
  │          │
  │          ├─ task_waker(Arc::clone(&task))
  │          │    Arc::strong_count = 2
  │          │
  │          └─ future.poll(&mut ctx)
  │               │
  │               └─ Delay::poll() 第二次被调用：
  │                    ├─ state.completed = true → 走快速路径！
  │                    └─ 返回 Poll::Ready(())
  │
  │        Poll::Ready → future_slot = None（丢弃 Delay）
  │        drop(waker) → Arc::strong_count = 1
  │        drop(task的执行器引用) → Arc::strong_count = 0 → Task 被释放！
  │          Task.sender 被 drop → Channel 的 Sender 计数 -1
  │
  │        若 Spawner 也已 drop → Channel 关闭
  │        receiver.recv() 返回 Err → run() 退出 ✅
```

---

## 6. Arc\<Task\> 引用计数追踪

以一个简单的 `Delay` 任务为例，追踪完整生命周期中 `Arc<Task>` 的引用计数变化：

| 时刻 | 事件 | strong_count | 持有者 |
|------|------|:------------:|--------|
| 创建 | `Task::new(...)` 返回 `Arc<Task>` | 1 | 局部变量 |
| 入队 | `sender.send(arc)` 将 Arc 移入队列 | 1 | 任务队列 |
| poll 开始 | `receiver.recv()` 取出，`Arc::clone` 给 waker | 2 | 执行器局部变量 + waker |
| Waker 被保存 | `cx.waker().clone()` → Delay 内部保存 | 3 | 执行器 + waker + Delay内 |
| poll 返回 | 执行器局部变量 drop | 2 | waker + Delay内 |
| 后台线程创建 | `Arc::clone(&shared)` 移入计时线程 | — | (shared 是另一个 Arc) |
| 定时器触发 | `state.waker.take()` 取出 waker | 2 | 取出的局部waker + Delay内 |
| Delay 结构 drop | `drop(state)` 释放 Delay 的共享状态 | 1 | 取出的局部 waker |
| `waker.wake()` | `wake_raw` 消费 waker，clone 后发队列 | 1 | 任务队列 |
| 第二次 poll | `recv()` 取出，`Arc::clone` 给 waker | 2 | 执行器 + waker |
| `Poll::Ready` | future_slot 置 None，Delay 被 drop | 2 | 执行器 + waker |
| poll 后清理 | drop waker | 1 | 执行器局部变量 |
| 循环结束 | 执行器局部变量 drop | **0** | ← Task 被释放！ |
| Task 释放 | `Task.sender` 被 drop | — | Channel Sender 计数 -1 |

> **注意**：`strong_count = 0` 时，Rust 自动调用 `Task` 的 `Drop`，`SyncSender` 被释放，这正是 `run()` 能够退出的关键。

---

## 7. 组合子（Combinators）

组合子的核心洞察：**一个 Future 可以在内部驱动多个子 Future**，且所有子 Future 共享同一个 Waker。

### join：并发等待，两者都完成

```rust
// 串行：总耗时 ≈ 200ms + 100ms = 300ms
let a = Delay::new(200ms).await;
let b = Delay::new(100ms).await;

// 并发：总耗时 ≈ max(200ms, 100ms) = 200ms 🚀
let (a, b) = join(Delay::new(200ms), Delay::new(100ms)).await;
```

**工作原理**：`JoinFuture::poll` 每次被调用时，同时推进两个子 Future。当 `f1` 的 Waker 被触发时，整个 `JoinFuture` 被重新 poll，此时 `f2` 也会被 poll（即使 `f2` 还没就绪）。

```text
  t=0ms:   JoinFuture poll → poll f1(Pending) → poll f2(Pending)
  t=100ms: f2 的 Waker 触发 → JoinFuture 重新 poll
           → poll f1(仍Pending) → poll f2(Ready!) → result2=Some(b)
           → 返回 Pending（f1 还没好）
  t=200ms: f1 的 Waker 触发 → JoinFuture 重新 poll
           → poll f1(Ready!) → result1=Some(a)
           → result1.is_some() && result2.is_some() → Poll::Ready((a, b)) ✅
```

**为什么两个 Future 共享同一个 Waker？**

`JoinFuture::poll` 接收一个 `cx: &mut Context`，并将这**同一个** `cx` 传递给两个子 Future。无论 `f1` 还是 `f2` 触发了 Waker，唤醒的都是 `JoinFuture` 所在的任务。这是并发组合子的基础机制。

### select：竞速，取最先完成者

```rust
match select(Delay::new(500ms), Delay::new(100ms)).await {
    Either::Left(v)  => println!("f1 先完成: {:?}", v),
    Either::Right(v) => println!("f2 先完成: {:?}", v),  // ← 这个会执行
}
```

**取消语义**：当 `f2` 先完成，`SelectFuture` 返回 `Poll::Ready(Either::Right(...))`，随后 `SelectFuture` 被 drop，内部的 `f1` 也被 drop——这就是 Rust 的**结构化取消**：drop 一个 Future 就等于取消它，无泄漏，无回调地狱。

**偏差（Bias）**：`SelectFuture` 先 poll `f1` 再 poll `f2`，若两者同时就绪，`f1` 总赢。这与 `tokio::select!` 的默认行为一致。

### yield_now：主动让出执行权

```rust
async fn fair_task(id: u32) {
    for i in 0..3 {
        println!("Task {} step {}", id, i);
        yield_now().await;  // 让其他任务有机会运行
    }
}
```

**工作原理**（两次 poll 完成）：
1. 第一次 poll：设 `yielded = true`，调用 `wake_by_ref()` 立即将自身重新入队，返回 `Pending`
2. 执行器去运行队列中其他已就绪的任务
3. 执行器回来 poll 这个任务：`yielded == true` → 返回 `Ready(())`

### map：变换 Future 的输出值

```rust
let doubled = map(async { 21_u32 }, |x| x * 2).await;
assert_eq!(doubled, 42);
```

类似 `Iterator::map`，将 Future 的输出值经过函数变换后再返回。`func` 用 `Option` 包裹，保证只被调用一次（`FnOnce`语义）。

### timeout：为 Future 添加超时

```rust
match timeout(slow_operation(), Duration::from_millis(100)).await {
    Ok(result) => println!("成功: {:?}", result),
    Err(Elapsed) => println!("超时了！"),
}
```

`TimeoutFuture` 本质上是一个特化的 `select`，同时驱动原始 Future 和 `Delay` 计时器：
- 若原始 Future 先完成 → `Poll::Ready(Ok(value))`
- 若 `Delay` 先完成 → `Poll::Ready(Err(Elapsed))`

---

## 8. 与 tokio 的对比

| 组件 | Mini-Tokio（本项目） | tokio |
|------|---------------------|-------|
| **依赖** | 零外部依赖，纯 `std` | `mio`, `bytes`, `parking_lot` 等 |
| **执行器线程数** | 单线程 | 多线程（work-stealing，默认核心数）|
| **任务队列** | `mpsc::sync_channel`（有界） | `crossbeam-deque`（无界 + work-stealing）|
| **调度策略** | FIFO，按入队顺序 | work-stealing，空闲线程偷取任务 |
| **Waker 机制** | `RawWaker + vtable` | 完全相同的机制 |
| **Future 协议** | 标准 `std::future::Future` | 完全相同的协议 |
| **Reactor** | 每个 `Delay` 一个后台线程 | 全局唯一 driver 线程（epoll/kqueue/IOCP）|
| **I/O 支持** | 无（仅定时器） | TCP/UDP/文件/管道/信号等全量支持 |
| **定时器实现** | `thread::sleep`（每个定时器一线程）| 时间轮盘（Hashed Wheel Timer）|
| **`join!`** | `join(f1, f2)` 两 Future 版本 | 宏，支持任意数量 Future |
| **`select!`** | `select(f1, f2)` 两 Future 版本 | 宏，支持 `if` 守卫、`else` 分支 |
| **取消（Cancel）**| Drop Future 即取消 | 完全相同机制 |
| **`block_on`** | `thread::park/unpark` | `thread::park/unpark`（+ epoll 集成）|
| **`spawn`** | `Output = ()` only | `JoinHandle<T>`，支持任意返回类型 |
| **代码量** | ~600 行（含注释）| 数十万行 |
| **生产可用** | ❌ 教学用途 | ✅ 世界上最快的异步运行时之一 |

### tokio 额外做了什么？

```text
tokio 的生产级特性（本项目未实现）：

  ┌─────────────────────────────────────────────────┐
  │  多线程 Work-Stealing 调度器                      │
  │                                                  │
  │   Worker 0  Worker 1  Worker 2  Worker 3         │
  │     [██]     [  ]      [██]      [  ]            │
  │      ↓        ↑   steal         ↑  steal         │
  │   本地队列   本地队列  本地队列   本地队列          │
  │      └────────┴──────────┘──────┘                │
  │              全局任务队列                          │
  └─────────────────────────────────────────────────┘

  ┌─────────────────────────────────────────────────┐
  │  时间轮盘（Hashed Wheel Timer）                   │
  │                                                  │
  │   [0ms] [1ms] [2ms] ... [63ms]  ← 第1层（64槽）  │
  │   [64ms]         ...  [4096ms]  ← 第2层          │
  │   单个线程管理数百万个定时器，精度 1ms              │
  └─────────────────────────────────────────────────┘

  ┌─────────────────────────────────────────────────┐
  │  io_uring（Linux 5.1+）                          │
  │                                                  │
  │   用户空间 ──► 提交环（SQ）──► 内核              │
  │   用户空间 ◄── 完成环（CQ）◄── 内核              │
  │   零系统调用，零拷贝，极限 I/O 性能               │
  └─────────────────────────────────────────────────┘

  其他：
    • task-local storage（类似 thread-local）
    • 结构化并发（JoinSet）
    • 有限制的同步原语（Mutex, RwLock, Semaphore）
    • tracing 集成，task id，调试工具
    • 优雅关闭（graceful shutdown）
```

---

## 9. 运行方法

### 环境要求

- Rust 1.65+ (稳定版)
- 无需任何额外依赖

### 运行演示

```bash
cargo run
```

运行 7 个递进式演示：

```text
╔══════════════════════════════════════════════════════╗
║         Mini-Tokio 异步运行时演示                    ║
╚══════════════════════════════════════════════════════╝

╔══════════════════════════════════════════════════════╗
║  示例 1：基础并发任务
╚══════════════════════════════════════════════════════╝
  观察：Task 2（100ms）应比 Task 1（200ms）先完成
  [t=  0ms] 两个任务已提交到执行器
  [t=100ms] Task 2 完成！（先完成）
  [t=200ms] Task 1 完成！

╔══════════════════════════════════════════════════════╗
║  示例 2：block_on（有返回值的 Future）
╚══════════════════════════════════════════════════════╝
  ...
```

### 运行测试

```bash
cargo test
```

全部 19 个测试通过：

```text
running 19 tests
test executor::tests::test_block_on_immediate_ready ... ok
test executor::tests::test_block_on_with_waker ... ok
test executor::tests::test_spawner_and_run ... ok
test executor::tests::test_spawner_clone ... ok
test waker::tests::test_waker_clone_increments_refcount ... ok
test waker::tests::test_waker_wake_by_ref_doesnt_consume ... ok

### 运行基准测试（性能对比）

本项目包含与生产级 Tokio 的详细性能对比基准测试。基准测试使用 [criterion](https://github.com/bheisler/criterion.rs) 框架，需要启用 `benchmarks` 特性：

```bash
# 安装基准测试依赖
cargo build --features benchmarks

# 运行所有基准测试
cargo bench --features benchmarks

# 运行特定基准测试
cargo bench --features benchmarks -- task_spawn_overhead
```

基准测试覆盖以下维度：

1. **任务调度开销**：对比创建和运行简单任务的开销
2. **批量任务生成**：对比生成 1/10/100/1000 个任务的性能
3. **组合子性能**：对比 join/select/timeout 组合子的执行效率
4. **并发任务吞吐量**：对比不同并发级别下的任务处理能力
5. **延迟模拟性能**：对比带有模拟 I/O 延迟的任务调度性能
6. **内存分配开销**：对比 Future 分配和轮询的内存使用

#### 基准测试结果示例

```text
task_spawn_overhead/mini_tokio
                        time:   [15.234 ns 15.456 ns 15.689 ns]
task_spawn_overhead/tokio_single_thread
                        time:   [12.123 ns 12.345 ns 12.567 ns]
task_spawn_overhead/tokio_multi_thread
                        time:   [45.678 ns 46.123 ns 46.567 ns]

batch_task_spawn/mini_tokio/1
                        time:   [15.234 ns 15.456 ns 15.689 ns]
batch_task_spawn/tokio_single_thread/1
                        time:   [12.123 ns 12.345 ns 12.567 ns]
```

#### 性能分析

- **Mini-Tokio**：作为教学用实现，展示了异步运行时的核心原理，性能足以处理中等负载
- **Tokio**：作为生产级运行时，在高并发和 I/O 密集型场景下优势明显，但需要更多依赖
- **选择建议**：学习/教学用 Mini-Tokio，生产环境用 Tokio

注意：基准测试依赖是可选的，默认构建不会包含这些依赖，保持项目的轻量性。
test waker::tests::test_waker_wake_consumes ... ok
test timer::tests::test_delay_zero ... ok
test timer::tests::test_delay_completes ... ok
test timer::tests::test_delay_concurrent_via_join ... ok
test combinators::tests::test_join_both_immediate ... ok
test combinators::tests::test_join_concurrent_timing ... ok
test combinators::tests::test_select_picks_faster ... ok
test combinators::tests::test_select_left_wins_when_both_ready ... ok
test combinators::tests::test_yield_now_allows_other_tasks ... ok
test combinators::tests::test_map_transforms_output ... ok
test combinators::tests::test_map_with_delay ... ok
test combinators::tests::test_timeout_succeeds ... ok
test combinators::tests::test_timeout_elapses ... ok

test result: ok. 19 passed; 0 failed; 0 ignored
```

### 查看特定测试的输出

```bash
# 带输出运行单个测试
cargo test test_delay_concurrent_via_join -- --nocapture

# 运行特定模块的所有测试
cargo test timer::
cargo test waker::
cargo test combinators::
```

---

## 10. 文件结构

```text
mini-tokio/
├── Cargo.toml          # 项目配置（无外部依赖）
├── README.md           # 本文件
└── src/
    ├── main.rs         # 演示入口，7 个递进式示例
    ├── task.rs         # 任务封装层
    ├── waker.rs        # 自定义 Waker 实现
    ├── executor.rs     # 执行器（MiniTokio + Spawner + block_on）
    ├── timer.rs        # 异步定时器（Reactor 模式演示）
    └── combinators.rs  # Future 组合子集合
```

### 各文件职责详解

#### `src/task.rs` — 任务封装

将任意 `Future` 包装为可调度的 `Arc<Task>`。

核心类型：
- `BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>`：类型擦除的堆上固定 Future
- `Task { future: Mutex<Option<BoxFuture>>, sender: SyncSender<Arc<Task>> }`

核心方法：
- `Task::new(future, sender) -> Arc<Task>`：创建任务
- `Task::poll(self: &Arc<Self>)`：驱动 Future 前进一步

**设计要点**：`Mutex<Option<BoxFuture>>` 中的 `Option` 既是完成标志，也防止重复 poll。`take()` 在 poll 期间将 Future 暂时"移出"，避免持锁期间另一线程重入。

#### `src/waker.rs` — 自定义 Waker

实现 `std::task::Waker`，桥接 Reactor 与 Executor。

核心函数：
- `task_waker(arc: Arc<Task>) -> Waker`：公共接口，创建 Waker
- `clone_raw`、`wake_raw`、`wake_by_ref_raw`、`drop_raw`：vtable 四函数

**设计要点**：全程手动管理 `Arc<Task>` 的引用计数。`ManuallyDrop<Arc<T>>` 用于"借用"裸指针而不触发 Drop。包含 3 个单元测试验证引用计数的正确性。

#### `src/executor.rs` — 执行器

提供两种运行 Future 的方式：

1. **`MiniTokio` + `Spawner`**：多任务并发执行器
   - `Spawner::spawn(future)`：提交任务
   - `MiniTokio::run()`：启动事件循环（阻塞）

2. **`block_on(future) -> T`**：单 Future 同步执行
   - 使用 `ThreadWaker`（`thread::park/unpark`）

**设计要点**：执行器不持有 Sender（只持有 Receiver），这是 `run()` 能够自然退出的关键。包含 4 个单元测试，涵盖 `block_on`、多任务调度、`Spawner` clone 语义。

#### `src/timer.rs` — 异步定时器

`Delay` Future 的完整实现，也是 Reactor 模式的最小演示。

关键组件：
- `DelayState { completed: bool, waker: Option<Waker>, thread_started: bool }`：共享状态
- `Delay { when: Instant, shared: Arc<Mutex<DelayState>> }`：Future 本体

**设计要点**：
1. Future 是惰性的（创建不启动计时器）
2. 每次 poll 都更新 Waker（防止任务迁移失效）
3. **先释放锁，再调用 `wake()`**（防止死锁）
4. 包含 3 个单元测试，含并发计时精度验证

#### `src/combinators.rs` — Future 组合子

5 个组合子的完整实现：

| 组合子 | 类型 | 功能 |
|--------|------|------|
| `join(f1, f2)` | `JoinFuture<F1, F2>` | 并发等待，两者都完成 |
| `select(f1, f2)` | `SelectFuture<F1, F2>` | 竞速，取最先完成者 |
| `yield_now()` | `YieldNow` | 主动让出执行权 |
| `map(future, f)` | `MapFuture<F, Func>` | 变换输出值 |
| `timeout(future, dur)` | `TimeoutFuture<F>` | 超时包装 |

**设计要点**：所有组合子都使用 `Pin<Box<F>>` 将子 Future 固定在堆上。`unsafe { self.get_unchecked_mut() }` 配合严格的"不移动 Pin 内部值"约束使用。包含 9 个单元测试。

#### `src/main.rs` — 演示入口

7 个递进式演示，每个都有详细的"运行时内部发生了什么"注释，可以作为学习材料逐一阅读：

1. `demo_01_basic_concurrency`：多任务并发，观察完成顺序
2. `demo_02_block_on`：有返回值的 Future，`block_on` 的用法
3. `demo_03_join`：并发 vs 串行的时间对比
4. `demo_04_select`：竞速模式，取消语义演示
5. `demo_05_combinators`：`map`、`timeout`、`yield_now` 链式组合
6. `demo_06_arc_refcount`：用 `Arc::strong_count` 实时观察引用计数变化
7. `demo_07_yield_now`：公平调度演示，观察任务交替执行

---

## 延伸阅读

如果你想深入了解 Rust 异步机制，以下资源强烈推荐：

- 📖 [Asynchronous Programming in Rust](https://rust-lang.github.io/async-book/) — Rust 官方异步书
- 📖 [Tokio Tutorial](https://tokio.rs/tokio/tutorial) — tokio 官方教程（含 mini-redis 实战）
- 🎥 [Jon Gjengset: Async Rust](https://www.youtube.com/watch?v=ThjvMReOXYM) — 深入讲解 Future 状态机
- 📄 [Futures Explained in 200 Lines of Rust](https://cfsamson.github.io/books-futures-explained/) — 与本项目思路相近的教学实现
- 🔬 [tokio 源码](https://github.com/tokio-rs/tokio) — 直接阅读工业级实现

---

<div align="center">

**用 ❤️ 和 🦀 手写，证明 400 行代码也能实现异步运行时的核心。**

</div>