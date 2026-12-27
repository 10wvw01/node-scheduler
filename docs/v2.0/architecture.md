# node-scheduler V2.0 · 系统总体设计

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 1. 目标与边界

业务进程写入 `SessionDataA`，希望拿回转换成大写的结果。数据池保存对象并通知本机调度器。调度器按配置找到 `TaskA`，优先让本机业务进程执行。若本机忙，就把任务和对象引用转交给其他节点。执行节点写入结果后，原业务进程收到回调。

| 组件 | 负责什么 | 具体例子 |
|---|---|---|
| Data Pool | 把业务对象存入 MinIO，向本机报告对象就绪 | `SessionDataA` 写成功后发 `data-a-ready` |
| Node Scheduler | 查找函数、选进程、转发任务和跟踪结果 | 找到 `TaskA`，本机不能执行时请求 B 接手 |
| Business Runtime | 加载 SO、调用业务函数、处理回调 | 读取 `pheromone`，写入 `PHEROMONE` |
| MinIO | 让不同节点按同一个引用读取对象 | A 写入后，B 用相同的桶名和对象键读取 |

Event 是对象就绪通知，Task 是一次函数执行请求，ObjRef 是存储对象的地址。四个调度 Actor 处理系统消息，业务 Actor 在业务进程中处理结果。每个节点独立调度，种子节点只帮助发现成员。样机不提供重启后仍能恢复的持久任务队列。

## 2. 谁使用系统

```mermaid
flowchart TD
U[业务发起者] --> A([写入输入并触发函数])
U --> B([接收结果])
A --> C([就近执行])
C -. 本机没有合适进程 .-> D([多跳调度])
E[运维人员] --> G([部署与发现成员])
E --> H([核查任务终态])
D --> H
B --> H
```

*发起者提交输入后等待结果。入队、执行结束和业务回调可能不同步，运维人员可分别核查。*

## 3. 软件架构与依赖

```mermaid
flowchart TD
BA[业务 Actor 与 SO] --> RT[Runtime SDK]
RT --> DS[DataSDK]
DS --> DP[Data Pool]
DP -->|Event| EA[Event Actor]
EA --> TG[触发管理]
TG --> SM[调度管理]
SM -->|任务| RT
SM --> RM[资源管理]
RM --> DM[成员管理]
SM --> TA[Task Actor 通信适配层]
DP --> M[(MinIO)]
```

*数据池报告对象就绪，调度器选择执行位置，Runtime 加载并运行函数。*

业务仓依赖 SDK 和插件 ABI，Runtime 依赖 DataSDK。三个仓统一引用 node-scheduler/common 这个独立 Go 模块。common 不反向依赖业务包。只有通信适配器引用 Proto.Actor。详细边界见 [数据池](https://github.com/10wvw01/data-pool/blob/feature/v2.0/docs/v2.0/design.md) 和 [业务](https://github.com/10wvw01/business/blob/feature/v2.0/docs/v2.0/design.md)。

## 4. 物理部署与通信

```mermaid
flowchart TD
subgraph N1[节点 A]
A[Scheduler Pod] <-->|UDS| R[Runtime Pod 与全量 SO]
P[Pool Pod] -->|UDS| A
R <-->|UDS| P
end
subgraph N2[节点 B]
B[Scheduler Pod] <-->|UDS| S[Runtime Pod 与全量 SO]
Q[Pool Pod] -->|UDS| B
S <-->|UDS| Q
end
A <-->|Proto.Actor Remote| B
P <-->|对象读写| M[(共享 MinIO)]
Q <-->|对象读写| M
```

*同一节点的三个 Pod 通过 UDS 通信。跨节点只传控制消息和引用，两端通过 MinIO 共享对象。*

## 5. 每一步回复能证明什么

| 通道 | 传递内容 | 收到响应可确认 |
|---|---|---|
| 进程内命名信箱 | 四类控制消息 | Send 只表示提交发送 |
| 本机 UDS | 对象字节、Event、资源报告、TaskEnvelope | 由各接口 ACK 定义 |
| 节点间 Protobuf | 成员、资源、任务引用、状态和回调 | TAKEN 只确认接管 |
| Pool 到 MinIO | JSON 对象及元数据 | 存储成功，事件尚未确认 |

## 6. 一次会话的六个视角

### S01 启动

```mermaid
sequenceDiagram
participant P as 本地Pool
participant N as 调度器
participant R as Runtime
participant B as 对端
N->>P: DP_HELLO / SUBSCRIBE_EVENTS
R->>N: NODE_HELLO
R->>R: 加载 SO 并校验签名
R->>N: REGISTER_RUNTIME 与首份资源样本
N->>B: Discovery.Register
B-->>N: RegisterAck
B->>N: Resource.Report
N->>N: 首份有效快照后允许选择 B
```

*节点完成握手后，还要收到对端首份有效资源报告，才能把任务发给它。*

### S02 本地执行

```mermaid
sequenceDiagram
participant A as 业务Actor
participant P as 本地Pool
participant N as 调度器
participant R as 本机 Runtime
A->>P: Put 输入
P->>N: EVENT
N-->>P: EVENT_ACK
N->>R: 本地预占后下发
R-->>N: Accepted
R->>P: Get 输入与 Put 结果
P->>N: actor 事件
N->>R: 通知原进程处理回调
R->>A: 构造消息并调用 OnMessage
A->>P: Get 结果并校验
R-->>N: Task 终态
```

*本机 Runtime 的 worker 读取输入并写回结果，第二个事件触发来源进程的回调。*

### S03 单跳

```mermaid
sequenceDiagram
participant A as 调度器A
participant B as 调度器B
participant R as 进程B
participant M as 共享存储
A->>A: 本机没有可用进程
A->>B: Task.Handoff 请求接手任务，携带输入引用
B-->>A: TAKEN
B->>R: 本地准入
R-->>B: 入队
B-->>A: Accepted
R->>M: 通过 B 的 Pool 读取输入并写回结果
B-->>A: 执行结束后 Completed
```

*A 把任务交给 B。B 在本地选择进程，入队和执行结束时分别通知 A。*

### S04 多跳

```mermaid
sequenceDiagram
participant A as 起点
participant B as 中转
participant C as 执行节点
participant R as 进程C
A->>B: Task.Handoff 请求 B 接手任务
B-->>A: TAKEN
B->>B: 本地队列满
B->>C: Task.Handoff 已访问 A 和 B
C-->>B: TAKEN
C->>R: 选择 C 的业务进程并下发
R-->>C: Accepted
C-->>A: Accepted
R-->>C: SUCCEEDED
C-->>A: Completed
```

*B 的进程队列已满，任务继续转给 C。C 直接向 A 报告执行结果。*

### S05 远端结果回调

```mermaid
sequenceDiagram
participant P as 写入地Pool
participant C as 调度器C
participant A as 调度器A
participant R as 来源Runtime
P->>C: actor 事件带原 Source
C-->>P: EVENT_ACK
C->>A: Task.Callback
A->>R: MESSAGE_DELIVER
R->>R: 构造器与业务 Actor 分别读结果
R-->>A: MessageAck
A-->>C: MessageAck
```

*C 根据结果事件中的 Source 找到 A，由 A 的原业务进程构造消息并读取结果。*

### S06 全部节点不足

```mermaid
sequenceDiagram
participant A as 起点
participant B as 中转
participant C as 末节点
A->>B: Handoff
B-->>A: TAKEN
B->>C: Handoff
C-->>B: TAKEN
C->>C: 本机无可用进程，也没有可转发节点
C-->>A: Completed FAILED NO_RESOURCE
A-->>C: StatusAck
```

*C 耗尽本地和远程候选后，直接向 A 报告 NO_RESOURCE，A 只结算一次。*

## 7. 调度器根据哪些信息选目标

```mermaid
flowchart TD
E[事件与配置] --> T[函数及需求]
L[本机进程资源表] --> D{本地可执行}
T --> D
D -->|是| R[Runtime 复核]
D -->|否| F[远端候选]
M[成员表与资源快照] --> F
F --> H[交给下一节点重复决策]
```

*调度器先查本机进程资源表。找不到合适的进程时，再查其他节点发来的资源报告。*

## 8. 异常处理

```mermaid
flowchart TD
X{异常发生在哪一步}
X -->|对象已写但通知失败| P[保留引用并核查会话]
X -->|明确未接管| N[排除目标再选]
X -->|下发结果不明| Q[查原实例]
Q --> K{结果确定}
K -->|否| U[标记 UNKNOWN 并告警]
K -->|是| C[按已知状态推进]
X -->|对象已过期| T[函数失败并反馈终态]
```

*明确拒绝时可以改选。超时后先查询原目标，避免同一任务在两处执行。*

## 9. 配置归属

[应用及集群配置](configuration.md) 确定触发规则和节点身份。[存储配置](https://github.com/10wvw01/data-pool/blob/feature/v2.0/docs/v2.0/configuration.md) 决定统一寻址及 TTL。[部署说明](https://github.com/10wvw01/business/blob/feature/v2.0/docs/v2.0/deployment.md) 约束全量 SO、工具链和启动顺序。禁止混用 V1.0 与 V2.0 消息格式。
