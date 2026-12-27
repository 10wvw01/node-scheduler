# 1. 模块总体设计

池化调度系统 V2.1 · Node Scheduler 详细设计

Node Scheduler 在每个节点上独立运行，负责把数据就绪事件转换成任务、选择执行进程，并把执行状态和业务结果送到相应位置。本章用 `node1` 发起、`node2` 中转、`node3` 执行的例子说明各模块如何配合。

**阅读目录**

| 章节 | 主要问题 |
|---|---|
| [1. 模块总体设计](01-overview.md) | 一个节点内有哪些进程和模块？ |
| [2. Actor 通信框架设计](02-actor.md) | 谁接收本机事件和跨节点消息？ |
| [3. 节点注册与发现管理模块](03-discovery.md) | 哪些节点可以直接通信？ |
| [4. Task触发管理模块](04-trigger.md) | 一条事件如何生成任务或回调消息？ |
| [5. 节点资源管理模块](05-resource.md) | 哪些资源还能分给新任务？ |
| [6. 调度管理模块（核心）](06-scheduler.md) | 何时本机执行，何时跨节点转发？ |
| [7. Task 生命周期管理](07-task-lifecycle.md) | 谁负责跟踪任务，超时后如何处理？ |
| [8. 业务消息路由与回调](08-message.md) | 结果如何回到最初的业务进程？ |
| [9. Runtime SDK 详细设计](09-runtime.md) | 谁加载 SO 并调用函数？ |

V2.1 仅调整详细设计的组织和表述，沿用 V2.0 的[接口契约](../v2.0/interfaces.md)、[数据结构](../v2.0/models.md)和[配置规则](../v2.0/configuration.md)。文中的 `task_A`、`task_B` 是任务实例的示例名称，实际运行用 TaskID 区分。节点之间转发同一任务时名称不变。

## 1.1 模块定位与职责边界

```mermaid
flowchart TD
P[数据池 Pod] -->|对象就绪事件| N[调度器 Pod]
N -->|下发 task_A| R[业务 Pod 内的 Runtime]
R -->|上报资源和执行状态| N
R <-->|读写业务对象| P
N <-->|任务和状态消息| X[node2 的调度器]
```

**图 1.1　一次业务请求为什么要经过三个 Pod？**

从 `node1` 的业务 Pod 开始读。业务进程把输入交给数据池，数据池保存成功后才通知调度器。调度器选定进程并下发 `task_A`，选中的进程再去数据池读取输入。图中这三条本机连线使用 Unix 域套接字（UDS）。若本机忙，调度器还可以沿右侧连线把任务交给 `node2`。

跨节点时，调度器传递任务参数和对象引用。各节点的数据池访问同一套 MinIO，调度器无需搬运对象内容。

## 1.2 内部软件架构

```mermaid
flowchart TD
E[Event Actor] --> G[Task触发管理]
G -->|计算任务| S[调度管理]
G -->|业务消息| M[回调路由]
T[Task Actor] -->|远程任务| S
T -->|任务状态| L[任务生命周期管理]
T -->|远程回调| M
D[Discovery Actor] --> C[成员表]
R[Resource Actor] --> V[资源视图]
C --> S
V --> S
S --> L
```

**图 1.2　哪条消息会触发选进程？**

从 Event Actor 开始看，本机事件要先查规则，确定是创建计算任务还是通知业务进程。再看 Task Actor 这条路径，其他节点已经创建好的任务可以直接参加调度。Discovery Actor 和 Resource Actor 分别提供“有哪些节点”和“各自还有多少资源”，供调度模块选择目标。

Actor 适配层负责传输和编解码。各管理模块保存自己的数据，替换通信框架时仍使用相同的调度规则。

## 1.3 模块间调用关系

```mermaid
sequenceDiagram
participant P as node1 数据池
participant G as node1 触发模块
participant S as node1 调度模块
participant R as node1 Runtime
P->>G: 通过 Event Actor 提交事件
G->>G: 按配置创建 task_A 并入队
G-->>P: 由订阅协程回复 EVENT_ACK
G->>S: 调度 worker 提交 task_A
S->>R: 选定进程，预留资源并下发
R-->>S: 确认入队
R-->>S: 函数返回后上报结果
```

**图 1.3　哪一步能说明函数已经执行完？**

按时间从上往下看。数据池收到 `EVENT_ACK` 时，调度器刚处理完输入事件。Runtime 回复已入队时，`task_A` 可能还在等空闲的 worker。只有 Runtime 在函数返回后上报执行结果，调度器才知道这次计算成功还是失败。排查任务停在哪一步，可以先找最后收到的那次回复。

如果本机无法接收 `task_A`，调度模块按第 6 章选择其他节点。对方直接处理已有任务，跳过事件匹配。

## 1.4 进程、Actor、Goroutine 并发模型

```mermaid
flowchart TD
I[各 Actor 从自己的信箱取消息] --> Q[待调度队列]
I --> M[业务消息队列]
I --> U[更新成员或资源记录]
Q --> W[调度 worker]
M --> C[回调 worker]
W --> L[加锁复核并预留资源]
L --> D[释放锁后发出请求]
```

**图 1.4　为什么等一个任务回复时，其他任务还能继续调度？**

Actor 从自己的信箱取出消息后，把调度和回调交给不同的后台协程。给 `task_A` 预留资源时，调度器短暂加锁，防止 `task_B` 同时占用同一份额度。发请求前就会释放锁，所以即使 `task_A` 还在等远端回复，`task_B` 也能继续查询剩余资源。

同一事件的队列空位检查和写入一起完成。同一 TaskID 的状态依次更新。按函数保护同分轮询的顺序，网络等待期间不占用成员表锁或调度锁。

## 1.5 初始化与退出机制

```mermaid
sequenceDiagram
participant S as node1 调度器
participant P as node1 数据池
participant R as node1 Runtime
participant N as node2 调度器
S->>S: 校验配置，启动四个 Actor
S->>P: 建立事件订阅
R->>S: 注册插件和进程身份
R->>S: 上报有效资源样本
S->>N: 注册节点并交换资源信息
Note over S,N: 收到退出信号
S->>S: 停止接收新任务和新事件
S->>N: 公布本机可用资源为零
S->>S: 等待已接任务结束，关闭连接和 ActorSystem
```

**图 1.5　节点什么时候可以开始接任务，退出时先停什么？**

`node1` 启动后先订阅数据池事件，等业务进程登记函数、上报可用资源，再向其他节点公布本机能力。退出时先让新任务不再进来，并把可用量报为零。已有任务仍需通过连接送回结果，所以要等它们结束或等待超时后，才关闭通信服务。

启动失败按相反顺序关闭已启动的服务。本机就绪后，发现其他节点失败不会阻止本地执行。退出等待超时要保留未确认的任务编号和最后状态。

## 1.6 代码目录及模块映射

下表区分现有代码入口和 V2.0 设计中计划新增的目录，方便对照源码。

| 代码位置 | 负责的工作 |
|---|---|
| [node.go](../../internal/node/node.go) | 启停服务、接收数据池事件、写回确认 |
| [stage.go](../../internal/node/stage.go) | 检查事件、创建任务和消息、交给对应 worker |
| [ledger.go](../../internal/node/noderesource/ledger.go)、[policy.go](../../internal/resource/policy.go) | 记录进程用量和预占，计算可用量 |
| [schedule.go](../../internal/node/scheduler/schedule.go)、[score.go](../../internal/node/scheduler/scoring/score.go) | 设计中扩展为两级筛选与统一打分 |
| [taskstate](../../internal/node/taskstate)、[runtime](../../internal/runtime) | 任务状态处理、业务函数执行与回调 |
| `internal/actor`、`internal/actor/protoactor` | 计划新增的通信接口和 Proto.Actor 实现 |
| `internal/node/discovery` | 计划新增的节点注册和发现模块 |
| `common/model`、`common/ipc`、`common/contract` | 共享数据类型、通信消息和资源定义 |

---

下一章　[2. Actor 通信框架设计](02-actor.md)
