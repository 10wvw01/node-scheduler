# node-scheduler V2.0 · Actor 通信框架

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 2.1–2.3 ActorSystem、信箱与适配层

```mermaid
flowchart TD
X[一个 Scheduler 进程] --> S[一个 ActorSystem]
S --> E[event-actor]
S --> T[task-actor]
S --> R[resource-actor]
S --> D[discovery-actor]
E --> Q[触发暂存]
T --> W[任务与状态处理]
R --> V[节点视图]
D --> M[成员表]
```

*四个 Actor 各有独立信箱，分别把事件、任务、资源和成员消息交给对应模块。*

每个名称在同一节点只注册一次。每个信箱串行处理单条消息，不为每个实例固定一条 OS 线程。远程连接只开放后三类。控制类请求和执行工作分离，避免任务排队导致状态查询饥饿。

```mermaid
flowchart TD
I[消息入信箱] --> K{版本和目标匹配}
K -->|否| N[返回协议错误]
K -->|是| Q{本地容量可用}
Q -->|否| B[请求返回 BUSY 或合并资源报告]
Q -->|是| H[保存回复地址与关联 ID]
H --> W[转交工作者]
W --> C[将完成消息投回信箱回复]
```

*信箱完成校验后把耗时操作交给工作线程，结果按请求 ID 返回。*

## 2.4–2.7 四个入口

```mermaid
sequenceDiagram
participant P as 订阅桥
participant E as EventActor
participant S as Stager
P->>E: EventDTO
E->>S: Stage
S-->>E: 已暂存或拒绝
E-->>P: EventAck
P->>S: ACK 写尝试结束后开放 gate
```

*事件整批暂存后才回复 ACK，订阅桥尝试写回后再放行任务。*

```mermaid
sequenceDiagram
participant A as 上游
participant T as TaskActor
participant L as 任务表
participant W as 调度池
A->>T: Task.Handoff
T->>L: 查重并原子登记接管
L->>W: 入有界待调度队列
L-->>T: 入队后 TAKEN 或撤销后 REJECTED
T-->>A: HandoffAck
```

*接收节点完成查重、登记和入队后才确认接管。入队失败时撤销登记。*

```mermaid
sequenceDiagram
participant A as 其他节点
participant R as ResourceActor
participant V as 资源管理
A->>R: Resource.Report
R->>V: ApplyReport
V->>V: 比较 epoch 和 sequence 后替换
```

*资源管理模块先核对节点实例，再按序号决定是否替换快照。*

```mermaid
sequenceDiagram
participant A as 新节点
participant D as DiscoveryActor
participant M as 成员管理
A->>D: Discovery.Register
D->>M: VerifyAndUpsert
M-->>D: 直连身份和成员线索
D-->>A: RegisterAck
```

*成员管理模块核验新节点身份，握手成功后返回可继续联系的节点地址。*

## 2.8–2.9 可替换通信接口

```mermaid
classDiagram
class ActorTransport {
<<interface>>
Register()
Start()
Send()
Request()
Stop()
}
ActorTransport <|.. ProtoTransport
ProtoTransport --> ActorSystem
ProtoTransport --> Remote
ProtoTransport --> ProtobufCodec
Scheduler --> ActorTransport
```

*调度器只调用 ActorTransport，框架连接和消息编解码由 ProtoTransport 管理。*

```mermaid
sequenceDiagram
participant A as 调用者
participant X as 本地适配器
participant Y as 目标适配器
participant B as 目标Actor
A->>X: Request 地址和领域消息
X->>X: Resolve PID 并编码 Envelope
X->>Y: Remote RequestFuture
Y->>B: 解码并分派
B-->>Y: 领域响应
Y-->>X: 同 request_id
X-->>A: 校验实例和类型后返回
```

*两端适配器负责地址转换和编解码，发送端核对请求 ID 后交付响应。*

映射为 SpawnNamed、Send、RequestFuture 及 Remote 的启动关闭操作。PID、Future、Context 和序列化注册仅出现在适配器内部。用内存替身验证同一套 [接口](interfaces.md)，切换框架不改变业务报文含义。

## 2.10 生命周期与失败

```mermaid
stateDiagram-v2
[*] --> Registered
Registered --> Ready: Start
Ready --> Recovering: handler panic
Recovering --> Ready: 恢复绑定
Ready --> Draining: Stop
Draining --> Stopped
Stopped --> [*]
```

*处理器恢复时重新绑定已有状态，关停时先处理完已接管的工作。*

处理器异常后以管理模块记录为准，不重放有副作用的请求。已接管任务由调度池继续推进。关闭顺序为停止入口、排空、结束远程连接、关闭系统。
