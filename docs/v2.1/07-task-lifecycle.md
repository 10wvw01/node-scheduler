# 7. Task 生命周期管理

池化调度系统 V2.1 · Node Scheduler 详细设计　｜　[返回总目录](01-overview.md)

任务生命周期管理记录 `task_A` 从创建到结束的全过程。它要让各节点知道谁有权继续调度、业务进程是否已接收、最终结果是否已经登记。本章重点说明接管、入队和执行完成的区别，以及消息丢失或迟到时怎样避免重复执行。

## 7.1 Task 唯一标识及调度上下文

```mermaid
flowchart TD
T[task_A 的 TaskID] --> X[node1 转给 node2]
T --> Y[node2 转给 node3]
X --> A[第一次转发的 AttemptID]
Y --> B[第二次转发的 AttemptID]
```

**图 7.1　同一任务转发两次，为什么要用两个编号？**

`node1` 把 `task_A` 发给 `node2`，`node2` 再发给 `node3`。两次转发都用同一个 `TaskID`，便于把日志串成一次执行。`AttemptID` 用来区分是哪一次交接。若 `node2` 等不到 `node3` 的回复，就用第二次转发的编号查询 `node3`，不能拿第一次的编号去查。

| 字段 | 什么时候变化 | 用来回答什么 |
|---|---|---|
| TaskID | 创建时生成，之后不变 | 各节点记录的是不是同一项任务？ |
| AttemptID | 每次新转发生成，查询时沿用 | 哪一次转发需要确认？ |
| request_id | 每次网络请求重新生成 | 回复对应哪次请求？ |
| Origin | 创建任务时确定 | 最终向谁报告？ |
| Source | 随业务请求保留 | 哪一个业务进程接收回调？ |
| Previous、VisitedNodes、HopCount | 按转发路径更新 | 从哪里来，还能往哪里去？ |

## 7.2 Task 生命周期

```mermaid
stateDiagram-v2
state "已创建 task_A" as Created
state "选择执行位置" as Choosing
state "等待接管回复" as Waiting
state "已由其他节点接手" as Taken
state "已进入业务进程队列" as Queued
state "查询目标进程或节点是否已接收任务" as Checking
state "已记录最终结果" as Done
[*] --> Created
Created --> Choosing
Choosing --> Waiting: 本机不足，转交其他节点
Choosing --> Queued: 本机确认入队
Choosing --> Done: 无可用目标
Waiting --> Choosing: 明确拒绝，排除原目标
Waiting --> Taken: 已接管
Waiting --> Checking: 接管回复超时
Choosing --> Checking: 本机下发超时
Checking --> Choosing: 确认未接收且允许改选
Checking --> Taken: 确认接管
Checking --> Queued: 确认入队
Taken --> Queued: 业务进程接收
Queued --> Done: 执行成功或失败
Taken --> Done: 直接收到最终结果
Waiting --> Done: 先收到最终结果
Checking --> Done: 查到最终结果
Done --> [*]
```

**图 7.2　哪些状态需要查询，哪些状态只要等待？**

从创建任务的 `node1` 看，`task_A` 在本机入队后，就可以直接等待执行结果。若需要转给 `node2`，中间多一步“等待接管回复”。`node2` 确认接手后，`node1` 就停止选目标，等待业务进程入队和执行完成的通知。

**只有下发后无法确认对方是否接收，才进入查询分支。** 假设 `node1` 把 `task_A` 发给 `node2`，500 ms 后仍没收到接管回复。`node1` 此时发的是“你接手了吗？”这样的状态查询，不会把 `task_A` 再发一遍。

| 得到的答复 | 图中接下来走哪条线 | `node1` 的动作 |
|---|---|---|
| 明确未接收且允许改选 | 返回“选择执行位置” | 排除刚才的目标，继续选 |
| `node2` 已接管，尚未找到进程 | 进入“已由其他节点接手” | 让 `node2` 继续安排，不再另发 |
| 业务进程已入队 | 进入“已进入业务进程队列” | 等执行结果 |
| 已经成功或失败 | 直接进入“已记录最终结果” | 记录一次结果，不必补等前面的回复 |
| 暂时查不到或查询也超时 | 停留在查询状态 | 继续查同一实例，到截止时间仍不明则告警 |

图中几条线都能直接到达最终结果，因为完成通知可能比接管回复更早到达。具体例子见本章图 7.8。

| 记录中的状态 | 含义 |
|---|---|
| Staged / Scheduling | 已创建并写入队列 / 正在选择执行位置 |
| Transferring / Delegated | 已发出转发请求 / 对方已确认接管 |
| Accepted | 业务进程已接收任务，可能还在排队 |
| Unknown | 未取得可靠回复，需查询 |
| SUCCEEDED / FAILED | 已确认成功或失败，不再退回前面的状态 |

执行进程还会区分排队、准备和运行。任务创建节点只需跟踪接管、入队与最终结果。

## 7.3 初始节点、中转节点、执行节点职责

```mermaid
flowchart TD
A[node1 创建 task_A] -->|请求接管| B[node2 负责下一步调度]
B -->|本机进程忙，继续转交| C[node3 选进程并执行]
C -->|报告入队和执行结果| A
```

**图 7.3　同一时刻谁有权决定下一步把任务发给谁？**

`node1` 创建 `task_A`，`node2` 确认接管后，选目标的责任转给 `node2`。等 `node3` 也确认接管，`node2` 只保留交给谁的记录。回到 `node1` 的箭头传递的是入队和执行结果，任务本身没有绕回去。这样即使三个节点都有任务记录，也只有一个节点会继续安排它。

| 角色 | 必须保存的信息 | 何时停止选择目标 |
|---|---|---|
| node1 初始节点 | TaskID、来源、首次转发记录、最终结果 | node2 确认接管后 |
| node2 中转节点 | 接管答复和下一跳，供 node1 查询 | node3 确认接管后 |
| node3 执行节点 | 执行进程、预占资源、任务状态 | Runtime 已确认入队后 |

实际角色取决于每次调度结果。同一节点可以同时创建并执行任务。

## 7.4 TaskHandoffAck 接管确认

```mermaid
sequenceDiagram
participant A as node1
participant B as node2 的 Task Actor
participant Q as node2 待调度队列
A->>B: Task.Handoff 请求接手 task_A
B->>B: 核对路径和实例，检查重复任务
B->>Q: 登记并尝试入队
alt 入队成功
B-->>A: HandoffAck TAKEN
else 队列满，撤销登记
B-->>A: HandoffAck REJECTED / BUSY
end
```

**图 7.4　接管回复为什么要等到登记和入队都成功？**

`node2` 先检查 `task_A` 是否已经处理过，再尝试写入自己的待调度队列。如果先答应接管、随后才发现队列已满，`node1` 已停止派发，`node2` 却没有任务可处理。因此队列满时要撤销这次登记并明确拒绝，两步都成功才回复 `TAKEN`。

协议中的回复名为 `HandoffAck`。同一尝试重复到达时返回已保存的答复。若相同 TaskID 已由另一次尝试接管，返回 `ALREADY_TAKEN` 并查询，不能再次入队。

## 7.5 TaskAccepted 入队确认

```mermaid
sequenceDiagram
participant S as node3 调度器
participant R as node3 Runtime
participant A as node1
S->>R: 下发 task_A
R->>R: 复核并加入执行队列
R-->>S: ACCEPTED
S->>A: Task.Accepted
A-->>S: StatusAck
```

**图 7.5　任务进了哪个队列才会发出入队确认？**

图中 `node3` 已经选好了具体进程。只有该进程的 Runtime 把 `task_A` 放进执行队列，`node3` 才向 `node1` 发送 `Task.Accepted`。如果所有 worker 都在忙，`task_A` 仍要排队。`node1` 此时可以确认任务有了执行进程，还不能判断函数是否成功。

`StatusAck` 确认已收到这份状态。若任务完成得很快，先收到最终结果也可以直接记录。

## 7.6 TaskCompleted 终态反馈

```mermaid
sequenceDiagram
participant R as node3 Runtime
participant C as node3 调度器
participant A as node1
R-->>C: TASK_STATUS 上报 task_A 成功或失败
C->>C: 释放执行进程的预占资源
C->>A: Task.Completed 携带结果和状态版本
A->>A: 核实来源并记录一次最终结果
A-->>C: StatusAck
```

**图 7.6　执行节点和创建节点分别完成什么工作？**

`node3` 的 Runtime 报告函数已经返回，`node3` 随即释放为 `task_A` 预留的本机资源，并把成功或失败发给 `node1`。`node1` 记录最终结果后用 `StatusAck` 回复。若这条确认丢失，`node3` 可以再次报告已有结果，无需重新运行函数。

若 node2 已接手但无可用进程、也无法继续转发，由 node2 向 node1 报告调度失败。此时不能再把失败解释为当初没有接手。

## 7.7 TaskResolve 状态查询

```mermaid
sequenceDiagram
participant A as node1
participant B as node2
A->>B: Task.Handoff 转交 task_A
B--xA: TAKEN 回复丢失
A->>A: 等待 500 ms 后标记为未知
A->>B: Task.Resolve 使用原 TaskID 和 AttemptID
alt 已经接管
B-->>A: 返回接管记录和下一跳
else 暂时没有记录
B-->>A: NOT_FOUND
A->>A: 继续查询 node2，不能另发
end
```

**图 7.7　查不到任务，为什么还不能交给另一个节点？**

图中的叉号表示 `node2` 已接手，但回复在途中丢失。`node1` 用原来的任务编号和转发编号询问 `node2`。如果查询比原接管请求更早到达，`node2` 还可能返回 `NOT_FOUND`。这只表示此刻没有记录，稍后原请求仍可能到达，因此不能据此把 `task_A` 改发 `node3`。

默认每 100 ms 查询一次，直到结果明确或到达任务截止时间。原实例重启、无法联系或截止时仍未知，都不能据此重发任务。记录 `UNKNOWN` 并告警，保留接收迟到结果的能力。本机下发不明时用 `TASK_RESOLVE` 查原进程。

## 7.8 重复消息、乱序消息处理

```mermaid
sequenceDiagram
participant A as node1
participant B as node2
participant C as node3
A->>B: 请求接手 task_A
Note over A,B: node2 已回复，但消息还在途中
B->>C: 继续转交 task_A
C-->>B: 已接手
C->>C: 进程执行完成
C-->>A: Task.Completed 成功
A->>A: 核实后记录成功
B-->>A: 之前发送的 TAKEN 现在到达
A->>A: 保留已记录的成功结果
```

**图 7.8　为什么先收到执行结果，后收到接管回复？**

按真实处理顺序，`node2` 先接手 `task_A`，再交给 `node3` 执行。但 `node2` 的确认和 `node3` 的完成通知各自直接发往 `node1`。假如前一条消息延迟，`node1` 会先知道任务已成功。此时再收到 `TAKEN`，只需核对记录，不能把已完成的任务改回等待状态。

同一报告者按 `revision` 识别旧消息。合法的重复状态只回复确认。跨节点时，`node3` 使用第二次转发的 AttemptID，`node1` 应结合 TaskID 和接管路径核实，不能只接受第一次转发的编号。

## 7.9 Task 结算及状态回收

```mermaid
flowchart TD
A[收到状态] --> B{任务和报告者身份都对得上吗}
B -->|否| Z[隔离并记录]
B -->|是| C{是否已有最终结果或收到旧版本}
C -->|是| K[仅回复 StatusAck]
C -->|否| D[更新任务与执行身份]
D --> E{已达终态}
E -->|是| F[执行节点释放资源，创建节点只记录一次结果]
E -->|否| K
F --> K
```

**图 7.9　为什么重复的完成通知还要回复？**

如果 `node1` 已经记录 `task_A` 成功，但它发回的确认丢了，`node3` 可能再次报告成功。`node1` 认出这是同一个任务的旧消息，就再次回复确认，让 `node3` 停止等待。成功次数仍记一次，执行节点也不会重复释放资源。

明确拒绝的 AttemptID 不复用，接收方保留拒绝记录。建议保留接管和状态记录到任务截止后 10 分钟，方便查询和识别迟到消息。过期执行请求必须拒绝。输入对象由数据池按 TTL 清理，任务结束时不直接删除。

---

上一章　[6. 调度管理模块（核心）](06-scheduler.md)　｜　下一章　[8. 业务消息路由与回调](08-message.md)
