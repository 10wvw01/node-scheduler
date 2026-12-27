# node-scheduler V2.0 · 任务生命周期

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 7.1–7.3 任务标识、状态与责任

```mermaid
classDiagram
TaskInstance --> RemoteTask
RemoteTask --> RoutingContext
RemoteTask --> SourceContext
RemoteTask --> ObjRef
RemoteTask --> TaskStatus
```

*转发过程中 TaskID 保持不变，每次转发尝试各有一个 AttemptID。*

request_id 对应单次网络交互。Origin 跟踪最终结果，当前接管者独占调度权，执行节点持有进程预占。Source 只决定结果送给谁。

```mermaid
stateDiagram-v2
[*] --> Staged
Staged --> Scheduling: 暂存放行
Scheduling --> Transferring: 本地耗尽
Transferring --> Scheduling: 明确拒绝后改选
Transferring --> Delegated: TAKEN
Scheduling --> Accepted: 本地入队
Scheduling --> Unknown: 本地超时
Transferring --> Unknown: 确认超时
Unknown --> Delegated: 确认接管
Unknown --> Scheduling: 确认未接管
Delegated --> Accepted: 远端入队
Accepted --> Terminal
Scheduling --> Terminal: 明确失败
Delegated --> Terminal: 终态先到
Unknown --> Terminal: 查到终态
Transferring --> Terminal: 终态先于接管回复
Terminal --> [*]
```

*确认丢失时任务进入 Unknown，随后可通过查询或晚到的终态完成结算。*

该图展示跟踪方状态。执行者额外维护排队和运行状态。Terminal 包含 SUCCEEDED 或 FAILED。中转节点保留下一跳，不再独立推进。

## 7.4–7.6 三种确认

```mermaid
sequenceDiagram
participant A as Origin
participant B as 中转
participant C as 执行节点
participant R as Runtime
A->>B: Handoff 尝试一
B-->>A: HandoffAck TAKEN
B->>C: Handoff 尝试二
C-->>B: HandoffAck TAKEN
C->>R: 下发并确认入队
C->>A: Task.Accepted
A-->>C: StatusAck
R-->>C: 函数返回
C->>A: Task.Completed
A-->>C: StatusAck
```

*接管逐跳确认，入队与执行终态由 C 直接通知 A，中转节点 B 无需转发终态。*

初始节点生成 TaskID，记录 Origin 和 Source，路径从自身开始。MaxHops=0 配置在创建时解析为已知合格成员数（含自己）减一，最低为零。每次实际接管追加目标并增加一跳。达到上限仍可本地执行。接收方校验路径、上一跳、目标实例及任务定义。已接管后不能把下游失败改报为接管拒绝。

A → B → C 时，B 确认接管后 A 仅跟踪，C 入队后直接通知 A。若 B 无候选则 B 直接向 A 报失败。中转节点保留接管记录供查询。明确未接管才可改选。丢 ACK 查询同一实例，查询不明或实例重启时保留 UNKNOWN，不据此重发。终态先到时禁止后续 Accepted 覆盖。源节点结算一次，执行节点释放本地账本。

## 7.7–7.9 查询、去重和回收

```mermaid
sequenceDiagram
participant A as 发送者
participant B as 原目标实例
A->>B: Handoff
B--xA: TAKEN 丢失
A->>A: 等待 500 ms 后进入 Unknown
A->>B: Resolve 同 TaskID 和 AttemptID
alt 已接管
B-->>A: TAKEN 和下一跳信息
else 请求未查到
B-->>A: NOT_FOUND
A->>A: 原目标继续查询至截止
end
```

*确认超时后，A 用原尝试标识查询 B。暂时查不到记录时仍不能改投。*

```mermaid
flowchart TD
A[收到状态] --> B{匹配任务和合法报告实例}
B -->|否| Z[隔离并记录]
B -->|是| C{终态已结算或旧修订}
C -->|是| K[仅回复 StatusAck]
C -->|否| D[更新任务与执行身份]
D --> E{已达终态}
E -->|是| F[执行地释放预占 起点记录一次终态]
E -->|否| K
F --> K
```

*首次终态触发结算。重复或迟到的状态只需确认，避免重复释放资源。*

同一 AttemptID 在发送端一旦明确 REJECTED 不再复用。接收端对明确未接管结果保留拒绝记录。下游反馈可早于上游确认，Origin 不以首跳 AttemptID 限制最终节点。确认来源与任务绑定有疑义时按接管链查询。未决记录到截止仍无法确认时告警，禁止用新任务覆盖。建议截止后保留 10 分钟，过期后拒绝原截止已过的请求。
