# 2. Actor 通信框架设计

池化调度系统 V2.1 · Node Scheduler 详细设计　｜　[返回总目录](01-overview.md)

本章说明一条消息到达调度器后，由哪个 Actor 接收、交给谁处理、何时给发送方回复。四个 Actor 负责收发消息，函数匹配、资源计算、进程选择和任务跟踪由各自的管理模块完成。

## 2.1 Actor 改造目标及设计原则

本机数据池继续通过 UDS 发送事件。节点间的任务、资源和注册消息使用 Proto.Actor Remote。管理模块只使用 `ActorTransport`，无需知道目标 Actor 在框架内部怎样寻址。

有回复的请求要保留请求编号和回复地址。等待网络、执行业务函数都不能占住 Actor 的信箱。

## 2.2 ActorSystem 与四个 Actor 的关系

```mermaid
flowchart TD
P[node1 的调度器进程] --> S[一个 ActorSystem]
S --> E[Event Actor]
S --> T[Task Actor]
S --> R[Resource Actor]
S --> D[Discovery Actor]
E --> G[处理本机事件]
T --> H[接管任务和传递状态或回调]
R --> V[更新节点资源]
D --> M[登记成员和同步地址]
```

**图 2.2**　每个节点只创建一套 ActorSystem。四个 Actor 各有独立信箱，只有后面三个接收跨节点消息。

注册名依次为 `event-actor`、`task-actor`、`resource-actor`、`discovery-actor`，同一进程内不能重名。

## 2.3 Actor 信箱及消息处理机制

```mermaid
flowchart TD
A[从信箱取出消息] --> B{版本与目标是否匹配}
B -->|否| X[拒绝并说明原因]
B -->|是| C{后续队列有空位吗}
C -->|有| D[保存请求编号和回复地址]
D --> E[交给对应模块]
E --> F[需要回复时按原编号返回结果]
C -->|无| G[新请求返回繁忙，资源报告只保留最新一份]
```

**图 2.3**　信箱依次处理消息，耗时工作由后台协程完成。调度队列已满时，已经接手的任务仍然可以被查询。

信箱按 Actor 串行处理消息，无需为每个 Actor 固定一个操作系统线程。重复的接管请求优先查询已保存的结果。

## 2.4 Event Actor 详细设计

```mermaid
sequenceDiagram
participant P as node1 数据池
participant U as node1 订阅协程
participant E as Event Actor
participant G as 触发模块
participant W as 调度 worker
P->>U: EVENT
U->>E: 转交事件
E->>G: Stage 查找规则并生成 task_A
G-->>E: 已放入待调度队列
E-->>U: 返回事件处理结果
U-->>P: 写回 EVENT_ACK
U->>W: 写操作已返回，可以调度 task_A
```

**图 2.4**　worker 即使提前取到了 task_A，也要等本机写回复的操作返回，避免它先执行并触发下一次通知。

这一步只保证本机操作顺序。若写回复失败，已入队的任务仍会调度，数据池将通知记为未确认。现有 [node.go](../../internal/node/node.go) 通过 `close(gate)` 唤醒 [stage.go](../../internal/node/stage.go) 中等待的 worker。

## 2.5 Task Actor 详细设计

```mermaid
sequenceDiagram
participant A as node1 调度器
participant T as node2 的 Task Actor
participant S as node2 调度模块
A->>T: Task.Handoff 请求接手 task_A
T->>S: 核对定义和路径，检查是否重复
alt 新请求且待调度队列有空位
S->>S: 登记并加入待调度队列
S-->>T: 已接手
T-->>A: HandoffAck TAKEN
else 新请求但队列已满
S-->>T: 未接手
T-->>A: REJECTED / BUSY
end
```

**图 2.5**　node2 回复 TAKEN 后就负责安排 task_A。此时它可能还没选定业务进程，node1 不能再把同一任务交给其他节点。

`Task.Handoff` 是本项目请求对方接手调度的消息。Task Actor 还处理状态查询、入队确认、完成通知和业务回调。详见[7. Task 生命周期管理](07-task-lifecycle.md)和[8. 业务消息路由与回调](08-message.md)。

## 2.6 Resource Actor 详细设计

```mermaid
sequenceDiagram
participant A as node1
participant R as node2 的 Resource Actor
participant V as node2 资源管理模块
A->>R: Resource.Report 上报 CPU 和内存
R->>V: ApplyReport
V->>V: 核对启动标识、序号和数值
V->>V: 更新 node1 的记录
```

**图 2.6**　node2 只用通过检查的新报告更新 node1 的资源。过期消息不会让一个失联节点重新参与调度。

资源广播是单向消息，无需逐条回复。报告中没有业务队列空位，详细计算见[5. 节点资源管理模块](05-resource.md)。

## 2.7 Discovery Actor 详细设计

```mermaid
sequenceDiagram
participant A as node3
participant D as node1 的 Discovery Actor
participant M as node1 成员管理模块
A->>D: Discovery.Register 提交身份和版本
D->>M: 检查身份、地址及摘要
M-->>D: 登记结果和已知节点地址
D-->>A: RegisterAck
```

**图 2.7**　node3 通过 node1 获得其他节点的地址后，还要逐个直接联系，才能确认对方身份。

成员同步使用 `Discovery.Sync`。注册和同步更新成员信息，CPU 和内存由 Resource Actor 单独接收。

## 2.8 Actor 通信适配层设计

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
Scheduler --> ActorTransport
ActorTransport <|.. ProtoTransport
ProtoTransport --> ActorSystem
ProtoTransport --> Remote
ProtoTransport --> ProtobufCodec
```

**图 2.8**　调度器只依赖 ActorTransport。更换 Actor 框架时，地址解析、连接管理和消息编码集中在适配器内调整。

| 接口 | 调用场景 | 适配器负责什么 |
|---|---|---|
| Register | 启动前注册四个名称 | 使用 SpawnNamed 创建指定名称的 Actor |
| Start / Stop | 启动与退出 | 管理 ActorSystem 和远程连接 |
| Send | 广播资源 | 提交单向消息，不等待对方处理 |
| Request | 请求注册、接管或查询 | 通过 RequestFuture 等待匹配的回复 |

PID、Future 和 Actor Context 只出现在适配器内部。测试可使用内存实现替换远程通信。

## 2.9 Proto.Actor Remote 与 Protobuf 通信机制

发送方用节点 ID 和 Actor 名查找远程地址。首次注册使用配置地址，后续查询成员表。适配器将协议版本、请求编号、发送实例、目标实例、消息名和内容编码为 Protobuf 消息。

收到回复后要核对请求编号、消息类型和发送实例。等待超时只能说明本机没有按时收到回复。对接管请求，发送方必须查原目标，不能直接重发任务。

## 2.10 Actor 生命周期及异常处理

```mermaid
flowchart TD
A[注册四个 Actor] --> B[启动通信]
B --> C[正常接收消息]
C -->|处理异常| D[恢复处理器并读取管理模块记录]
D --> C
C -->|退出| E[停止接收新工作]
E --> F[等待已接任务结束]
F --> G[关闭远程连接和 ActorSystem]
```

**图 2.10**　Actor 恢复后先查已经处理过的请求，避免再次创建任务。正常退出时，最后才关闭传递任务状态的连接。

处理器恢复不自动重放写入或下发请求。超过退出时限仍未确认的任务要记录 TaskID 和最后状态，样机不保证调度器重启后恢复内存中的任务。

---

上一章　[1. 模块总体设计](01-overview.md)　｜　下一章　[3. 节点注册与发现管理模块](03-discovery.md)
