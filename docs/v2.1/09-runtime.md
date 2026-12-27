# 9. Runtime SDK 详细设计

池化调度系统 V2.1 · Node Scheduler 详细设计　｜　[返回总目录](01-overview.md)

Runtime SDK 随业务进程一起启动，负责加载业务 SO、注册进程、采集资源和执行任务。调度器决定把 `task_A` 发给哪个进程，Runtime 在接收时做最后一次检查，再让 worker 调用函数。本章说明从注册到函数返回，各环节如何协作。

## 9.1 Runtime SDK 内部架构

```mermaid
flowchart TD
Main[业务入口] --> Run[runtime.Run]
Run --> Reg[注册客户端]
Run --> Probe[资源采集器]
Run --> Queue[Task Queue]
Queue --> Workers[Worker Pool]
Reg --> Loader[插件加载器]
Workers --> Loader
Workers --> SDK[绑定来源的 DataSDK]
Run --> Adapter[业务回调处理]
Adapter --> Loader
```

**图 9.1　业务进程启动后，哪个组件负责真正运行函数？**

业务入口调用 `runtime.Run` 后，注册客户端向调度器报告这个进程能执行哪些函数，采集器定期报告剩余资源。收到 `task_A` 时，先把它放入执行队列，再由空闲 worker 取得已加载的函数并调用。若收到的是业务回调，则走图中另一条路径，由回调处理模块调用消息构造函数。

`internal/runtime` 负责启动各组件。业务代码通过任务 API 和 DataSDK 访问参数与对象，无需直接连接远端 Actor 或持有 MinIO 凭据。

## 9.2 Runtime 注册与身份分配

```mermaid
sequenceDiagram
participant R as node1 Runtime
participant P as node1 数据池
participant N as node1 调度器
participant L as Loader
R->>P: DP_HELLO
R->>N: NODE_HELLO
N-->>R: 所需插件清单与配置摘要
R->>L: 按顺序检查全部 SO 和符号
L-->>R: 平台、签名和文件摘要
R->>N: REGISTER_RUNTIME
N-->>R: RuntimeIdentity 和采样周期
```

**图 9.2　为什么 Runtime 要先联系数据池，再向调度器注册？**

Runtime 先用 `DP_HELLO` 确认本机数据池服务的应用，再用 `NODE_HELLO` 取得调度器要求的插件清单。只有本机 SO 能提供清单里的全部函数，才提交正式注册。最后一条回复给出本次运行的进程身份和采样周期，调度器之后靠这个身份区分新旧进程。

注册请求提供进程通信地址、实例、平台、worker 数、队列容量和完整插件清单。`RuntimeIdentity` 包括 SchedulerEpoch、RuntimeID、ProcessID。调度器重启或业务进程重新注册后，不能复用失效的身份。

## 9.3 SO 加载、函数查找及签名校验

```mermaid
flowchart TD
A[按清单读取 SO] --> B{文件名和文件类型合规吗}
B -->|是| C{平台和 Go 构建条件兼容吗}
C -->|是| D[加载插件，按导出名查找函数]
D --> E{函数签名匹配吗}
E -->|是| F[缓存函数并记录文件摘要]
B -->|否| X[停止注册并报告失败项]
C -->|否| X
E -->|否| X
```

**图 9.3　文件存在、函数名也对，为什么还可能注册失败？**

找到 SO 文件只完成了第一步。加载器还要检查平台和构建条件，打开插件，再核对导出函数的参数和返回值。例如配置要求一个返回业务消息的构造函数，而插件只提供同名的普通计算函数，最后一项检查就会失败。这样可以在接收任务前发现调用方式不匹配。

按 `app.json` 中 `functions` 和 `messages` 的顺序读取清单。SO 读取、加载或符号查找失败时记录文件名和导出名。调度器只校验清单摘要，不加载插件。

## 9.4 资源采集与上报

```mermaid
sequenceDiagram
participant R as node1 采集协程
participant Q as Runtime 执行队列
participant S as node1 调度器
loop 每 100 ms
R->>R: 读取 cgroup 的 CPU 和内存数据
R->>Q: 查询占用和活动任务
Q-->>R: 返回当前记录
R->>S: RESOURCE_REPORT 携带身份和序号
end
```

**图 9.4　当 worker 正忙时，调度器怎么知道进程还剩多少资源？**

资源采集由独立协程每 100 ms 执行一次。它从操作系统读取 CPU 和内存，从 Runtime 取得队列和活动任务，再把同一轮数据发给调度器。即使 `task_A` 还在运行，也不用等它结束才知道当前负载。下一轮报告继续使用同一进程身份，序号递增。

首份有效采样之前暂停接受任务。资源计算、过期判断和多个进程共享配额时的汇总方式见[5. 节点资源管理模块](05-resource.md)。

## 9.5 Task 接收及二次准入

```mermaid
flowchart TD
A[收到 task_A] --> B{同一 TaskID 已处理吗}
B -->|是| C[返回原接收结果]
B -->|否| D{目标身份、截止时间和函数有效吗}
D -->|否| R[明确拒绝并说明原因]
D -->|是| E{资源报告有效、余量足够且队列有空位吗}
E -->|否| R
E -->|是| Q[同时登记 TaskID 并写入队列]
Q --> K[回复 ACCEPTED]
```

**图 9.5　调度器已经选中了进程，Runtime 为什么还能拒绝？**

调度器选进程时看到的是上一轮报告。若 `task_B` 在 `task_A` 送达前占了最后一个队列位置，Runtime 就得明确拒绝 `task_A`。另一种情况是同一个 TaskID 已经接收过，此时直接返回原来的处理结果，不再入队。只有新任务通过所有检查并成功登记后，才回复 `ACCEPTED`。

接收时限取本地限制与任务剩余时间的较小值。检查与写入期间不能让并发请求抢占同一个空位。队列已满时立即拒绝，避免发送方一直等待。

## 9.6 Task Queue 与 Worker Pool

```mermaid
flowchart TD
Q[容量有限的任务执行队列] -->|领取 task_A| W[worker1]
Q -->|领取 task_B| V[worker2]
W --> A[独立的函数参数和 DataSDK]
V --> B[独立的函数参数和 DataSDK]
```

**图 9.6　如果两个 worker 都在忙，第三个任务去哪里？**

假设 worker1 正在跑 `task_A`，worker2 正在跑 `task_B`。此时 `task_C` 到达，只要通过准入且队列还有空位，就先在队列中等待。哪个 worker 先空闲，就由它领取下一项。若队列也满了，Runtime 会在接收阶段明确拒绝，因此“已经入队”和“已经开始执行”是两个不同时间点。

每个任务只由一个 worker 领取。开始准备或运行后释放排队位置，CPU 和内存仍随任务跟踪到结束。这里的 worker 执行业务函数，与第 4 章负责选择调度目标的协程职责不同。

## 9.7 函数执行及 DataSDK 绑定

```mermaid
sequenceDiagram
participant W as node3 的 worker1
participant L as 插件加载器
participant F as 业务函数
participant P as node3 的 DataSDK
W->>L: 按 SO 和导出名获取函数
L-->>W: 已校验的函数
W->>P: 为 task_A 绑定 node1 的业务来源
W->>F: 传入任务参数和本次调用的 SDK
F->>P: Get 读取输入引用
P-->>F: SessionDataA
F->>P: Put 写入 ResultDataB
F-->>W: 返回执行结果
```

**图 9.7　为什么每次执行都要绑定本次任务的 DataSDK？**

假设 `node3` 同时为 `node1` 执行 `task_A`、为 `node2` 执行 `task_B`。两个任务都能通过 `node3` 的数据池读写对象，但它们的结果要回到不同进程。worker 在调用函数前给每个任务准备带有各自来源的 DataSDK，函数写入结果时就会保留正确的回调地址。

worker 也要分别保存输入缓存。结果写入 MinIO 后，由 `node3` 的数据池通知本机调度器，再按来源地址发回调。

## 9.8 执行结果及状态上报

```mermaid
sequenceDiagram
participant W as node3 的 worker1
participant R as node3 Runtime
participant S as node3 调度器
participant A as node1 调度器
W-->>R: task_A 返回成功、错误或发生异常
R->>S: TASK_STATUS 携带任务 ID 和状态版本号
S->>S: 释放本机预占资源
S->>A: Task.Completed
A-->>S: StatusAck
R->>S: 后续资源报告更新当前用量
```

**图 9.8　函数返回成功后，为什么还不能判定业务已经完成？**

沿图中箭头看，worker1 返回后，`node3` 的 Runtime 上报执行状态，调度器释放 `task_A` 的资源并通知 `node1`。到这里能确认的是函数执行状态。业务通知还要沿第 8 章的回调路径送回原进程。若函数已返回成功而业务进程没收到结果，应继续核查结果事件和回调记录。

函数返回错误或发生 panic 时记录失败。任务状态和采样报告到达顺序可能不同，按进程身份、任务 ID 和版本号忽略旧记录。进程退出时先停止接收新任务，等待已接任务完成后注销。

---

上一章　[8. 业务消息路由与回调](08-message.md)
