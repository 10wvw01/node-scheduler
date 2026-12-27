# node-scheduler V2.0 · 调度进程与并发模型

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 1.1–1.3 模块边界与调用关系

```mermaid
flowchart TD
Pool[数据池] --> E[Event Actor]
E --> ST[Stager]
ST -->|task| Q[任务队列]
ST -->|actor| M[消息路由]
TA[Task Actor] --> Q
Q --> S[Scheduler]
S -->|本地| R[Runtime]
M --> R
S -->|跨节点| X[Transport]
DA[Discovery Actor] --> D[成员表]
RA[Resource Actor] --> L[资源管理]
D --> L
L --> S
```

*本地事件和远端任务汇入同一调度队列，回调消息单独路由到来源进程。*

## 模块与并发边界

每节点运行一个 Scheduler，持有一个 ActorSystem。internal/actor/protoactor 独占框架类型、远程地址解析、Protobuf 转换及 Future。四个常驻 Actor 只校验消息、投递有界工作队列和回复。队列满在接管前返回 BUSY，资源快照按节点合并最新值。网络等待不得占用信箱或账本锁。

| 入口 | 所有者 | 处理 |
|---|---|---|
| event-actor | internal/node/stage.go | 本地 UDS 订阅桥接。校验应用与对象类型，按 category + type 遍历 app.json。task 构建 Task，actor 构建消息。整批预留队列，失败整批拒绝。写 EVENT_ACK 后放行，写失败也不重复暂存 |
| task-actor | internal/node/scheduler | 处理接管、查询、终态及回调。远程 Task 直接进入 Schedule，不再匹配事件 |
| resource-actor | internal/node/noderesource | 校验已注册实例及递增序号，更新节点视图 |
| discovery-actor | internal/node/discovery | 注册、交换成员、确认新实例和离线恢复 |

本地继续按 app.json 加载元数据。Runtime 注册时提供全量 SO 能力，Scheduler 不挂载 SO。删除 Stager 对 Pool Epoch、OBJECT_RETAIN 及续租的依赖。任务终态仍需释放进程预占、清理跟踪记录。

## 1.4 并发模型

```mermaid
flowchart TD
I[订阅 goroutine] --> A[信箱串行取消息]
A --> J{工作类型}
J -->|资源| U[按节点合并快照]
J -->|任务| W[调度工作池]
J -->|消息| V[回调工作池]
W --> G[按函数保护轮询游标]
G --> B[短锁预占]
B --> O[释放锁后异步下发]
O --> Z[状态合并与结算]
```

*工作线程在锁内复核预占，释放锁后再下发，让其他任务能继续选取资源。*

同一事件的整批容量检查与入队在一个临界区完成。调度工作者从快照选择，再以账本锁复核。不可同时持有成员表锁和调度锁等待 I/O。任务状态按 TaskID 串行合并，网络 Future 完成后重新投递本地结果。工作池使用可取消 context，满载先拒绝新工作，不丢弃已确认接管的任务。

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

启动失败逆序关闭已启动的句柄。未就绪时对新事件明确拒绝。远端发现失败不阻塞本地执行。

```mermaid
flowchart TD
A[收到退出信号] --> B[停止接管和事件入口]
B --> C[发布零可用量]
C --> D{在预算内排空}
D -->|是| E[释放资源并关监听]
D -->|否| F[记录未决 ID 与状态]
F --> E
E --> G[停止 ActorSystem]
```

*退出时先停止接单，再等待在途任务结束。超过等待预算就记录未决任务。*

## 1.6 目标包与改造点

| 包或文件 | 变更 |
|---|---|
| internal/node/node.go | 编排各服务启动、就绪与退出 |
| internal/actor、internal/actor/protoactor | 新增框架接口与实现 |
| internal/node/discovery | 新增成员表和直连验证 |
| internal/node/stage.go | 事件桥接和整批暂存 |
| internal/node/noderesource、internal/resource | 节点汇总及进程预占 |
| internal/node/scheduler、scoring | 分层调度，共用计算函数 |
| internal/node/taskstate、internal/runtime | 接管记录、执行及回调 |
| common/model、common/ipc、common/contract | 统一身份、对象引用、报文和配额 |
