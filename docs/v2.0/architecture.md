# node-scheduler V2.0 · 系统总体设计

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 1. 目标与边界

用一次输入说明系统如何选进程、跨节点传任务、共享对象、找回原业务 Actor。每个节点独立决策。种子只帮助发现成员，MinIO 只保存对象。样机不提供跨重启的持久任务队列。Task 表示一次函数执行，Event 表示对象就绪，ObjRef 定位对象。调度 Actor 与业务进程中的 Actor 分别负责控制消息和业务回调。

## 2. 谁使用系统

```mermaid
flowchart TD
U[业务发起者] --> A([写入输入并触发函数])
U --> B([接收结果])
A --> C([就近执行])
C -. 本地耗尽 .-> D([多跳调度])
E[运维人员] --> G([部署与发现成员])
E --> H([核查任务终态])
D --> H
B --> H
```

椭圆表示用例。提交成功后发起者仍需等结果。运维可分别核对入队、执行终态和业务完成，三者可能不同步。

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

## 5. 通道和确认边界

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

### S02 本地执行

```mermaid
sequenceDiagram
participant A as 业务Actor
participant P as 本地Pool
participant N as 调度器
participant R as 本地Worker
A->>P: Put 输入
P->>N: EVENT
N-->>P: EVENT_ACK
N->>R: 本地预占后下发
R-->>N: Accepted
R->>P: Get 输入与 Put 结果
P->>N: actor 事件
N->>A: 经 Runtime 构造消息
A->>P: Get 结果并校验
R-->>N: Task 终态
```

### S03 单跳

```mermaid
sequenceDiagram
participant A as 调度器A
participant B as 调度器B
participant R as 进程B
participant M as 共享存储
A->>A: 本地候选耗尽
A->>B: Handoff 携带引用
B-->>A: TAKEN
B->>R: 本地准入
R-->>B: 入队
B-->>A: Accepted
R->>M: 通过 B 的 Pool 读取输入并写回结果
B-->>A: 执行结束后 Completed
```

### S04 多跳

```mermaid
sequenceDiagram
participant A as 起点
participant B as 中转
participant C as 执行节点
participant R as 进程C
A->>B: Handoff 路径 A
B-->>A: TAKEN
B->>B: 本地队列满
B->>C: 新尝试 路径 A B
C-->>B: TAKEN
C->>R: 本地执行
R-->>C: Accepted
C-->>A: Accepted
R-->>C: SUCCEEDED
C-->>A: Completed
```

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
C->>C: 本地耗尽且无未访问节点
C-->>A: Completed FAILED NO_RESOURCE
A-->>C: StatusAck
```

## 7. 决策依赖

```mermaid
flowchart TD
E[事件与配置] --> T[函数及需求]
L[进程账本] --> D{本地可执行}
T --> D
D -->|是| R[Runtime 复核]
D -->|否| F[远端候选]
M[成员表与资源快照] --> F
F --> H[交给下一节点重复决策]
```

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

## 9. 配置归属

[应用及集群配置](configuration.md) 确定触发规则和节点身份。[存储配置](https://github.com/10wvw01/data-pool/blob/feature/v2.0/docs/v2.0/configuration.md) 决定统一寻址及 TTL。[部署说明](https://github.com/10wvw01/business/blob/feature/v2.0/docs/v2.0/deployment.md) 约束全量 SO、工具链和启动顺序。禁止混用 V1.0 与 V2.0 线协议。
