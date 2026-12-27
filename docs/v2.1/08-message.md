# 8. 业务消息路由与回调

池化调度系统 V2.1 · Node Scheduler 详细设计　｜　[返回总目录](01-overview.md)

业务回调模块要把执行结果交还给发起请求的业务进程。即使 `task_A` 经 `node2` 转到 `node3` 执行，也应由 `node1` 上最初发起请求的业务 Actor 收到消息。本章说明怎样保留来源、定位进程、构造消息并确认处理结果。函数执行状态由[7. Task 生命周期管理](07-task-lifecycle.md)独立跟踪。

## 8.1 SourceContext 来源身份管理

```mermaid
flowchart TD
A[node1 的业务进程注册] --> B[生成 SourceContext]
B --> E[node1 的输入事件]
E --> T[task_A 携带原来源]
T --> R[node3 执行时绑定 DataSDK]
R --> P[node3 的结果事件保留来源]
P --> C[将回调送回 node1 原进程]
```

**图 8.1　task_A 经过多次转发后，node3 怎么知道结果要送给谁？**

`node1` 的业务进程发起请求时，系统把节点和进程身份写进 `SourceContext`。`task_A` 经过 `node2` 转到 `node3`，这份来源信息一直保留。`node3` 的业务函数写入结果时，DataSDK 又把它带入结果事件。回调模块因此可以直接找到 `node1` 的原进程，不必反向追查每一次转发。

`Source.Node` 包括节点 ID 和本次启动标识。`RuntimeID` 和 `ProcessID` 一起确定原进程。`Origin` 表示创建本次任务的节点，后续事件创建新任务时可能改变，`Source` 仍指向最初的业务进程。

## 8.2 本节点业务 Actor 回调

```mermaid
sequenceDiagram
participant P as node1 数据池
participant S as node1 调度器
participant R as node1 来源 Runtime
participant A as 业务 Actor
P->>S: actor 类事件 data-b-ready
S->>S: 查询 messages 并生成 MessageID
S->>R: MESSAGE_DELIVER
R->>R: 构造业务消息
R->>A: OnMessage
A-->>R: 处理完成
R-->>S: MessageAck
```

**图 8.2　本机产生的结果怎样送到业务 Actor？**

`node1` 的数据池报告结果已就绪，调度器用事件名找到回调规则，生成 `MessageID`。发现原业务进程也在 `node1` 后，调度器直接通过本机连接发送 `MESSAGE_DELIVER`。接着由 Runtime 构造消息并调用 `OnMessage`。这条路径不需要给回调重新打分或另选业务进程。

投递前检查来源实例仍然有效，并核对消息构造函数与插件摘要。原进程已退出时不能改投同名新进程。

## 8.3 跨节点业务 Actor 回调

```mermaid
sequenceDiagram
participant C as node3 调度器
participant A as node1 调度器
participant R as node1 原业务进程
participant P as node1 数据池
C->>A: Task.Callback 携带事件与构造器
A->>A: 核对原进程身份和插件摘要
A->>R: MESSAGE_DELIVER
R->>P: NewResultNotify 读取结果
R->>R: Bind 和 OnMessage
R->>P: OnMessage 再次读取并核对内容
R-->>A: MessageAck
A-->>C: MessageAck
```

**图 8.3　node3 写出的结果，为什么 node1 能直接读到？**

两个节点的数据池访问同一套 MinIO。`node3` 通过 `Task.Callback` 发回结果引用和构造函数信息，`node1` 的原业务进程拿引用就能从本机数据池读出结果。图中最后两条回复把业务处理结果从 Runtime 传给 `node1` 调度器，再返回 `node3`，让发送方知道回调是否完成。

`Task.Callback` 复用 Task Actor，携带 MessageID、事件、构造函数名、SO 摘要和是否附带引用的配置。中转过 `task_A` 的 `node2` 不参与此次回调。

## 8.4 MessageBuilder 调用机制

```mermaid
flowchart TD
E[Runtime 收到回调事件] --> B[调用 NewResultNotify]
B --> G[通过 DataSDK 读取 ResultDataB]
G --> M[生成带会话 ID 的通知]
M --> C{attach_objs 是否开启}
C -->|是| Y[把通知和对象引用一起传递]
C -->|否| N[只传通知]
Y --> A[业务 Actor 执行 OnMessage]
N --> A
```

**图 8.4　关闭 attach_objs 后，构造函数还能读取结果吗？**

可以。先看判断框上方，`NewResultNotify` 已经用事件里的引用读取结果并提取会话 ID。之后才判断要交给业务 Actor 什么内容。开启时，业务 Actor 收到通知和引用，可以再取原始结果。关闭时，它只收到构造好的通知，无法从这条消息取得原对象引用。

样例把 `attach_objs` 设为真，因为业务 Actor 要再读一次结果，核对实际内容是否为 `PHEROMONE`。两次读取都在来源 Runtime 内完成，不创建新任务。

## 8.5 Message ACK、去重及异常处理

```mermaid
flowchart TD
M[收到 MessageID] --> D{是否已有处理记录}
D -->|已完成| C[返回保存的 MessageAck]
D -->|正在处理| W[等首次处理结束]
W --> C
D -->|首次收到| B[构造消息并调用业务 Actor]
B --> S[保存成功或失败结果]
S --> C
```

**图 8.5　同一个回调请求到达两次，会执行两遍吗？**

Runtime 先按 `MessageID` 查找处理记录。第二条请求到达时，若第一条仍在执行，两条请求就等待同一份结果。若第一条已经结束，就直接返回保存的成功或失败回复。只有找不到处理记录时才调用构造函数和业务 Actor，所以识别重复请求的能力受记录保存时间限制。

| 情况 | 返回或处理 |
|---|---|
| 原业务实例失效 | `SOURCE_GONE` |
| 消息构造失败或构造函数异常退出 | `MESSAGE_BUILD_FAILED` 或 `BUILDER_PANIC` |
| 业务 Actor 异常退出 | `ACTOR_PANIC` |
| 等待确认超时 | 记为未确认，不重新写入结果对象 |

单进程缓存保留 10 分钟，最多 10000 项，包括失败结果。超出缓存范围或进程重启后，不能依靠旧记录识别重复消息。`MessageAck` 和 `Task.Completed` 分别确认回调与任务结果，二者不能互相替代。

---

上一章　[7. Task 生命周期管理](07-task-lifecycle.md)　｜　下一章　[9. Runtime SDK 详细设计](09-runtime.md)
