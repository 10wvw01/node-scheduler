# node-scheduler V2.0 · 消息路由与业务回调

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

当 C 执行了 A 发起的任务，C 的数据池只通知 C 的调度器。消息路由模块读取事件中的来源信息，把结果引用送回 A。A 的 Runtime 负责调用消息构造函数和业务 Actor。

## 8.1 如何记住最初发起请求的业务进程

```mermaid
flowchart TD
A[来源 Runtime 注册身份] --> B[SourceContext]
B --> E[输入事件]
E --> T[Task]
T --> R[远端执行 SDK]
R --> P[结果事件]
P --> C[Callback]
C --> A
```

*业务请求每经过一个节点都保留原始 Source，结果沿这个地址返回发起进程。*

Source.Node 由节点 ID 与本次启动的 UUID组成。RuntimeID 和 ProcessID 唯一确定来源实例。Origin 可以在下一次事件创建新任务时改变，Source 保持不变。

## 8.2–8.3 本地与跨节点回调

```mermaid
sequenceDiagram
participant P as 本地Pool
participant N as 调度器
participant R as 来源Runtime
P->>N: category 为 actor
N->>N: 匹配 messages 并生成 MessageID
N->>R: MESSAGE_DELIVER
R-->>N: MessageAck
```

*结果在来源节点产生时，调度器直接向本地 Runtime 投递消息。*

```mermaid
sequenceDiagram
participant C as 结果节点
participant A as 来源节点
participant R as 来源Runtime
participant P as 来源Pool
C->>A: Task.Callback 携带事件与构造器
A->>A: 核对原进程身份和插件摘要
A->>R: MESSAGE_DELIVER
R->>P: NewResultNotify 读取结果
R->>R: Bind 和 OnMessage
R->>P: OnMessage 再次读取并核对内容
R-->>A: MessageAck
A-->>C: MessageAck
```

*结果在 C 产生时，C 把引用送回 A，由 A 的构造器和业务 Actor 分别读取。*

## 8.4–8.5 怎样避免业务回调被重复执行

Runtime 按 `MessageID` 识别重复请求。首次请求调用 `NewResultNotify` 构造业务消息，再交给 `OnMessage`。`MessageAck` 只回复回调处理结果，函数执行结果由 `Task.Completed` 单独报告。

```mermaid
flowchart TD
M[收到消息] --> D{处理过这个消息 ID 吗}
D -->|是| C[等待首次处理结束或返回已保存的结果]
D -->|否| B[构造器读取原事件引用]
B --> A{attach_objs}
A -->|真| R[附加引用]
A -->|假| N[只传构造结果]
R --> O[OnMessage]
N --> O
O --> K[Completed 后缓存 ACK]
```

*构造器始终可以读引用。attach_objs 只控制业务 Actor 最终能否收到引用。*

```mermaid
stateDiagram-v2
[*] --> Received
Received --> Building: 首次
Received --> Cached: 重复
Building --> Delivered: 构造成功
Building --> Failed: 构造错误
Delivered --> Cached: 完成
Delivered --> Failed: 回调异常
Failed --> Cached
Cached --> [*]
```

*同一 MessageID 的重复请求复用处理结果，避免反复调用业务回调。*

来源身份过期返回 SOURCE_GONE。构造失败 MESSAGE_BUILD_FAILED，构造器 panic 为 BUILDER_PANIC，业务 panic 为 ACTOR_PANIC。失败也缓存结果。沿用单进程 10 分钟、10000 项缓存，超窗或重启不保证重复抑制。ACK 超时记未确认，不重写结果。
