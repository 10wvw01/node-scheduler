# node-scheduler V2.0 · Actor 通信框架

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

调度器用四个 Actor 接收消息。事件交给任务触发模块，远程任务交给调度模块，资源报告更新可用量，注册请求更新节点名单。Actor 自己不执行 SO 中的业务函数。

## 2.1–2.3 ActorSystem、信箱与适配层

```mermaid
flowchart TD
X[一个 Scheduler 进程] --> S[一个 ActorSystem]
S --> E[event-actor]
S --> T[task-actor]
S --> R[resource-actor]
S --> D[discovery-actor]
E --> Q[查找函数并生成任务或消息]
T --> W[任务与状态处理]
R --> V[节点视图]
D --> M[成员表]
```

*四个 Actor 各有独立信箱，分别把事件、任务、资源和成员消息交给对应模块。*

每个名称在同一节点只注册一次。每个信箱串行处理单条消息，不为每个实例固定一条 OS 线程。远程连接只开放后三类。状态查询单独处理。即使调度队列已满，其他节点仍能查询之前发来的任务。

```mermaid
flowchart TD
I[消息入信箱] --> K{版本和目标匹配}
K -->|否| N[返回协议错误]
K -->|是| Q{处理队列有空位吗}
Q -->|否| B[请求返回 BUSY 或合并资源报告]
Q -->|是| H[保存回复地址与关联 ID]
H --> W[交给后台协程处理]
W --> C[把处理结果交回 Actor 回复]
```

*信箱完成校验后把耗时操作交给后台协程，结果按请求 ID 返回。*

## 2.4 Event Actor 怎样接收本机事件

Data Pool 和 Node Scheduler 分别运行在两个 Pod 中。调度器用本机 Unix 域套接字（UDS）订阅事件。下图展示一条事件成功生成任务的过程。

```mermaid
sequenceDiagram
participant P as Data Pool
participant U as 调度器的订阅协程
participant E as Event Actor
participant G as 任务触发模块
participant W as 调度 worker
P->>U: EVENT 对象已就绪
U->>E: 转交事件
E->>G: Stage 查找函数并创建任务
G->>G: 将任务写入待调度队列
G-->>E: 已入队
E-->>U: 返回事件处理结果
U-->>P: 尝试写回 EVENT_ACK
U->>W: 写操作返回，可以开始调度
W->>W: 调用 Schedule
```

*worker 可能很早就取到了任务，但必须等订阅协程的写操作返回，才开始选进程。*

**为什么要等？** 如果没有这一步，worker 一取到任务就可能开始执行，甚至在调度器回复输入事件前写出结果、触发下一次通知。先回复再开始调度，可以保证本机处理顺序，也让数据池无需等函数执行完才收到回复。

这里等的是本机写操作返回，无法保证数据池已经收到 ACK。写失败时，已入队的任务照常处理，数据池将通知记为未确认。现有 [node.go](../../internal/node/node.go) 用 `close(gate)` 唤醒 [stage.go](../../internal/node/stage.go) 中等待的 worker。V2.0 在接收事件时增加 Event Actor，保留这个顺序。

## 2.5 Task Actor 怎样接手其他节点的任务

`Task.Handoff` 是本项目定义的跨节点调度请求名。A 找不到合适的本地进程，就把已经建好的任务交给 B，请 B 负责接下来选进程或继续转发。请求包含函数、资源需求、输入对象引用和已访问节点。

```mermaid
sequenceDiagram
participant A as 节点 A
participant B as 节点 B 的 Task Actor
participant S as B 的调度模块
A->>B: Task.Handoff 请求 B 负责调度
B->>S: 检查任务是否重复、路径是否有效
alt 新任务且调度队列有空位
S->>S: 登记任务并加入待调度队列
S-->>B: 已接管
B-->>A: HandoffAck TAKEN
else 新任务但队列已满
S-->>B: 未接管
B-->>A: HandoffAck REJECTED / BUSY
end
```

*B 回复 TAKEN 后，A 只跟踪结果。B 仍要找本地进程，找不到时可以转给 C。*

B 的**待调度队列**存放还没选定进程的任务。只有业务进程的**执行队列**接收任务后，才会有 `Task.Accepted`。重复请求和超时处理见[任务生命周期](06-task-lifecycle.md)。

## 2.6 Resource Actor 如何更新其他节点的可用资源

每个节点只广播自己的 CPU 和内存情况。接收方用节点启动标识和报告序号排除旧数据。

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

## 2.7 Discovery Actor 怎样登记新节点

新节点先提交身份、地址、应用和插件版本。注册成功后，双方可以直接交换资源报告。

```mermaid
sequenceDiagram
participant A as 新节点
participant D as DiscoveryActor
participant M as 成员管理
A->>D: Discovery.Register
D->>M: VerifyAndUpsert
M-->>D: 本机身份和其他节点地址
D-->>A: RegisterAck
```

*成员管理模块核验新节点身份，握手成功后返回可继续联系的节点地址。*

## 2.8 调度模块如何调用通信框架

业务模块通过 `ActorTransport` 指定目标节点、Actor 名和消息。换通信框架时，由适配器负责转换地址、编码消息和接收回复。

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

### Proto.Actor 接口对应关系

| 调度模块的调用 | 适配器调用 | 返回后能确认什么 |
|---|---|---|
| Register | SpawnNamed | 指定名称已注册 |
| Send | Send | 本机已提交发送请求 |
| Request | RequestFuture | 成功时收到与请求 ID、类型和目标实例匹配的回复 |
| Start / Stop | 启动或关闭 Remote 和 ActorSystem | 启动或停止节点通信 |

只有适配器直接使用 Proto.Actor 的 PID、Future、Context 和 Protobuf 编解码。测试可以使用内存实现验证同一套[通信接口](interfaces.md)。

## 2.10 Actor 如何启动、恢复和退出

启动时先注册四个名称，再启用通信。关闭时先停止接受新任务，等待已经接手的工作结束。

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

*Actor 恢复后从管理模块读取之前的处理记录，防止同一任务被再次提交。*

退出时最后关闭远程连接和 ActorSystem。
