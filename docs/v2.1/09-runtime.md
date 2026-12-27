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

**图 9.1**　业务入口调用 runtime.Run 后，注册、采样、任务执行和回调都在业务进程内部进行。任务执行和回调共用插件加载器。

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

**图 9.2**　Runtime 先核对数据池和调度器的应用配置，再逐个检查所需函数。注册成功后，后续资源报告和任务回复都带上这次注册取得的身份。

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

**图 9.3**　所有节点使用同一套 SO。Runtime 除了检查计算函数，还要检查回调构造函数，缺少任何一项都不能完成注册。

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

**图 9.4**　采集协程定时上报，worker 同时执行任务。第一次读取 CPU 计数后还要等下一次采样，才能计算有效用量。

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

**图 9.5**　从调度器选定进程到 task_A 到达期间，task_B 可能已占用最后一个位置。Runtime 只在入队成功并记下任务后回复成功。

接收时限取本地限制与任务剩余时间的较小值。检查与写入期间不能让并发请求抢占同一个空位。队列已满时立即拒绝，避免发送方一直等待。

## 9.6 Task Queue 与 Worker Pool

```mermaid
flowchart TD
Q[容量有限的任务执行队列] -->|领取 task_A| W[worker1]
Q -->|领取 task_B| V[worker2]
W --> A[独立的函数参数和 DataSDK]
V --> B[独立的函数参数和 DataSDK]
```

**图 9.6**　worker1 和 worker2 可以并行执行不同任务。若两个 worker 都在忙，后来的任务要在队列里等待，直到有 worker 空闲。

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

**图 9.7**　task_A 在 node3 运行，但它的 DataSDK 保留 node1 的业务来源。写出结果后，回调模块因此能找到 node1 的发起进程。

不同任务不能共用可变的来源信息和输入缓存。SDK 通过执行节点的数据池访问 MinIO，写入结果后由该数据池通知本机调度器。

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

**图 9.8**　worker1 返回后，node3 上报执行结果并更新资源。node1 还要单独核对业务回调，才能确认整个会话成功。

函数返回错误或发生 panic 时记录失败。任务状态和采样报告到达顺序可能不同，按进程身份、任务 ID 和版本号忽略旧记录。进程退出时先停止接收新任务，等待已接任务完成后注销。

---

上一章　[8. 业务消息路由与回调](08-message.md)
