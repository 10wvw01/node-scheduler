# node-scheduler V2.0 · 调度进程与并发模型

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

每个节点运行一个 Node Scheduler。它接收数据池的事件或其他节点发来的任务，决定由哪个业务进程执行，并追踪执行结果。下面按“接收消息、安排执行、反馈结果”的顺序介绍各模块。

## 1.1–1.3 模块边界与调用关系

```mermaid
flowchart TD
Pool[独立的数据池 Pod] -->|本机 UDS| E[Event Actor]
E --> ST[任务触发模块]
ST -->|task| Q[任务队列]
ST -->|actor| M[消息路由]
TA[Task Actor] --> Q
Q --> S[调度模块]
S -->|本地| R[Runtime]
M --> R
S -->|跨节点| X[通信适配器]
DA[Discovery Actor] --> D[成员表]
RA[Resource Actor] --> L[资源管理]
D --> L
L --> S
```

*本地事件先生成任务，再与远端任务一起进入调度流程。回调消息直接发给原业务进程。*

### 四个 Actor 把消息交给谁

每个调度器进程创建一个 ActorSystem。Actor 接收和校验消息，后台协程处理需要等待的操作。只有 `internal/actor/protoactor` 使用 Proto.Actor 的类型和远程通信接口。

| 入口 | 负责处理的代码 | 处理结果 |
|---|---|---|
| Event Actor | [stage.go](../../internal/node/stage.go) | 按事件类别和名称创建任务或回调消息，通知订阅协程向数据池回复 |
| Task Actor | `internal/node/scheduler` 和任务状态模块 | 接手其他节点的任务，处理状态查询、完成通知和跨节点回调 |
| Resource Actor | `internal/node/noderesource` | 只用当前节点实例的新报告更新 CPU 和内存 |
| Discovery Actor | `internal/node/discovery` | 记录通过身份校验的节点地址，处理重启和离线 |

**以一次输入为例**　收到 `data-a-ready` 后，`Stage` 查出 `libvoicetask.so` 和 `TaskA`，创建任务。调度 worker 调用 `Schedule` 选择进程，选中的 Runtime 加载 SO 并调用函数。调度器只读配置和插件摘要，不加载 SO。V2.0 用 MinIO 的对象有效期取代旧版共享内存对象的续期与释放。

## 1.4 多个任务同时到达时如何处理

```mermaid
flowchart TD
E[本机事件] --> G[按规则创建任务或回调消息]
G -->|任务| Q[待调度队列]
T[远端接管请求] -->|接管成功| Q
G -->|消息| R[消息队列]
Q --> W[调度 worker 选择进程]
R --> C[回调 worker 查找来源进程]
W --> L[再次核对并预留资源]
L --> D[释放锁后下发]
D --> S[按任务 ID 更新结果]
```

*调度和回调分别排队。进程资源只在核对和登记时加锁，等待网络回复时其他任务仍能选择进程。*

- 一个事件生成的所有任务必须一起写入。队列放不下时，拒绝这条事件。接管队列已满时，对新请求明确回复 `BUSY`。
- 多个 worker 可以并行选进程，最终预留资源时再检查一次。按函数更新轮询顺序，按任务 ID 依次处理该任务的状态变化。
- 资源报告只保留同一节点最新的有效数据。等待网络回复时不占用 Actor 信箱，也不持有成员表或调度锁。后台协程通过 `context` 接收停止信号。

## 1.5 启停

```mermaid
sequenceDiagram
participant N as Node
participant P as Pool
participant T as Transport
participant R as Runtime
N->>N: 加载应用及集群配置
N->>T: Register 四个 Actor 并 Start
N->>P: 建立唯一订阅
R->>N: 注册能力及身份
N-->>R: 返回采样周期
R->>N: RESOURCE_REPORT
N->>T: 启动发现和广播
```

*本地服务先完成订阅与进程注册，再向其他节点发布可用资源。*

启动失败逆序关闭已启动的服务。未就绪时对新事件明确拒绝。远端发现失败不阻塞本地执行。

```mermaid
flowchart TD
A[收到退出信号] --> B[停止接管和事件入口]
B --> C[发布零可用量]
C --> D{现有任务能在超时前结束吗}
D -->|是| E[释放资源并关监听]
D -->|否| F[记录未决 ID 与状态]
F --> E
E --> G[停止 ActorSystem]
```

*退出时先停止接单，再等待在途任务结束。超时就记录尚未确认的任务。*

## 1.6 目标包与改造点

| 包或文件 | 变更 |
|---|---|
| internal/node/node.go | 编排各服务启动、就绪与退出 |
| internal/actor、internal/actor/protoactor | 新增框架接口与实现 |
| internal/node/discovery | 新增成员表和直连验证 |
| internal/node/stage.go | 检查事件、生成任务或消息并放入对应队列 |
| internal/node/noderesource、internal/resource | 节点汇总及进程预占 |
| internal/node/scheduler、scoring | 分层调度，共用计算函数 |
| internal/node/taskstate、internal/runtime | 接管记录、执行及回调 |
| common/model、common/ipc、common/contract | 统一身份、对象引用、报文和配额 |
