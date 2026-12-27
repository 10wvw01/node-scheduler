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

**图 8.1**　SourceContext 随输入、任务和结果一起传递。node3 写结果时依然保留 node1 的进程身份，避免把结果发给执行任务的进程。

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

**图 8.2**　当 task_A 在 node1 执行并写回结果时，调度器可以通过本机 UDS 直接找到来源进程，无需其他节点参与。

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

**图 8.3**　node3 的调度器把结果引用发给 node1。node1 的业务进程通过本机数据池读取 MinIO 中的同一对象，处理完成后把回复传回 node3。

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

**图 8.4**　构造函数总能读取事件中的引用。attach_objs 只决定业务 Actor 收到通知时，是否还能得到原对象引用。

样例开启 `attach_objs`。构造函数第一次读取结果提取会话 ID，业务 Actor 第二次读取以核对输出是否为 `PHEROMONE`。构造函数在业务 Runtime 执行，不创建新的计算任务。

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

**图 8.5**　同一 MessageID 的重复请求共用首次处理结果。这可以避免网络回复延迟时，业务 Actor 被反复调用。

| 情况 | 返回或处理 |
|---|---|
| 原业务实例失效 | `SOURCE_GONE` |
| 消息构造失败或构造函数异常退出 | `MESSAGE_BUILD_FAILED` 或 `BUILDER_PANIC` |
| 业务 Actor 异常退出 | `ACTOR_PANIC` |
| 等待确认超时 | 记为未确认，不重新写入结果对象 |

单进程缓存保留 10 分钟，最多 10000 项，包括失败结果。超出缓存范围或进程重启后，不能依靠旧记录识别重复消息。`MessageAck` 和 `Task.Completed` 分别确认回调与任务结果，二者不能互相替代。

---

上一章　[7. Task 生命周期管理](07-task-lifecycle.md)　｜　下一章　[9. Runtime SDK 详细设计](09-runtime.md)
