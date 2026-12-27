# node-scheduler V2.0 · 调度管理

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 6.1–6.3 统一调度入口

```mermaid
flowchart TD
E[本地事件创建] --> S[Schedule]
T[Task Actor 已接管] --> S
S --> L[ScheduleLocal]
L -->|已入队| A[跟踪终态]
L -->|状态未知| Q[查询原目标]
L -->|候选耗尽| R[ScheduleRemote]
L -->|无效任务| F[失败]
R -->|已接管| W[保留路由记录]
R -->|确认未接管| N{还有候选}
N -->|有| R
N -->|无| F
R -->|超时| Q
```

*本地调度只有在候选耗尽时才转向远端。下发结果未知时先查询原目标。*

```mermaid
sequenceDiagram
participant G as Stager
participant T as TaskActor
participant S as Scheduler
participant L as Ledger
alt 本地创建
G->>S: 新建 TaskInstance
else 远程接管
T->>S: 恢复定义与来源
end
S->>L: 获取进程快照
S->>S: ScheduleLocal
```

*新建任务和已接管任务都先读取本机进程快照，执行同一套本地筛选。*

- 将原 Schedule 的 NO_RESOURCE 终态上移。ScheduleLocal 先筛 READY、平台、函数、有效样本、两项资源满足请求且队列有位的进程。评分后按序预占并调用 Runtime 二次准入。明确资源拒绝释放预占再试，状态未知先查询。只有本地候选耗尽才进入 ScheduleRemote。
- 排除自身、已访问、本轮已拒绝、实例失效、未就绪和快照陈旧节点。资源条件仅为 CPU 和内存可用量分别除以对应总量，均严格大于配置阈值。总量非正或可用量越界视为非法报告。节点不比较任务需求，不看队列，不做源端远程预占。
- 两级共用 float64 公式 `((1 - reqCPU/availCPU) + (1 - reqMem/availMem))/2`。请求和分母均须为正。按原始分数降序，负分保留。同分按 ProcessID 或 NodeID 升序，以应用、SO、函数、层级为键轮询，确认接受或接管时推进游标。
- 例：请求 1000m、1024 MiB，节点容量 4000m、4096 MiB，余量 500m、512 MiB。两项均为 12.5%，得分 −1，仍可转发。余量恰为 10% 即淘汰。

## 6.4–6.5 进程选择

```mermaid
flowchart TD
P[进程快照] --> R{身份有效且能力匹配}
R -->|是| D{两项资源均满足需求}
D -->|是| Q{队列有位}
Q -->|是| S[统一评分与同分轮询]
S --> B{预占复核成功}
B -->|是| A[下发]
B -->|否| X[检查下一候选]
R -->|否| X
D -->|否| X
Q -->|否| X
```

*进程必须同时满足函数能力、资源需求和队列容量。选中后还要复核预占。*

## 6.6–6.7 节点选择

```mermaid
flowchart TD
H{剩余跳数大于零} -->|否| E[结束远程选择]
H -->|是| A[过滤已访问 已拒绝 无效实例]
A --> B{CPU 与内存可用率均严格过阈值}
B -->|否| C[剔除]
B -->|是| D[按统一公式排序]
D --> K[按函数轮询同分节点]
K --> G[复核实例后发送]
```

*节点只按 CPU 和内存可用率做资源准入。即使得分为负，也保留在候选集合中。*

## 6.8–6.9 计算与轮询

同一任务请求 1000m、1024 MiB，节点容量均为 4000m、4096 MiB。

| 可用 CPU / 内存 | CPU 分 | 内存分 | 综合分 | 结论 |
|---|---:|---:|---:|---|
| 400m / 2048 MiB | — | — | — | CPU 恰为 10%，剔除 |
| 500m / 512 MiB | −1 | −1 | −1 | 候选 |
| 2000m / 2048 MiB | 0.5 | 0.5 | 0.5 | 候选 |
| 3000m / 3072 MiB | 0.667 | 0.667 | 0.667 | 首选 |

同分组 B、C 按 ID 排序。连续三次成功选择为 B → C → B。仅展示时舍入。候选变化对新组长度取模，游标更新受函数锁保护，网络调用期间释放锁，未决选择保留占位。

## 6.10–6.12 下发与多跳

```mermaid
sequenceDiagram
participant S as Scheduler
participant L as Ledger
participant R as Runtime
S->>L: Reserve
S->>R: TaskEnvelope
R->>R: 身份 截止 样本 资源 队列复核
alt 成功入队
R-->>S: ACCEPTED
else 明确拒绝
R-->>S: REJECTED
S->>L: 取消预占并选下一进程
end
```

*调度器先预占资源，Runtime 再复核并入队。明确拒绝后才能释放预占、尝试下一进程。*

单跳和多跳完整时序见 [总体设计 S03、S04](architecture.md)。每个接管节点均先尝试本地。远程发送者不携带预选进程身份。

## 6.13–6.14 防环和异常

```mermaid
flowchart TD
A[收到转发] --> B{旧请求有记录}
B -->|有| C[返回缓存结果]
B -->|无| D{路径有效且目标未访问并有预算}
D -->|否| X[拒绝接管]
D -->|是| E[追加本机并增加一跳]
E --> F[先本地调度]
F -->|耗尽| G{尚可转发}
G -->|是| H[新 AttemptID]
G -->|否| I[向 Origin 反馈失败]
```

*接管者先检查访问路径，再将自己追加到路径中。跳数用尽时仍可本地执行。*

路径必须无重复、起点为 Origin、末端为 Previous，HopCount 等于路径长度减一。拒绝的尝试不写入成功路径。何时可改选见 [任务生命周期](06-task-lifecycle.md)。
