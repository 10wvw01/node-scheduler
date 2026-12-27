# 4. Task触发管理模块

池化调度系统 V2.1 · Node Scheduler 详细设计　｜　[返回总目录](01-overview.md)

Task触发管理模块把一条数据就绪事件转换成待调度任务或回调消息。它决定要调用哪个 SO 中的哪个函数，并准备输入引用和资源需求。选择执行位置由调度模块负责，业务代码由 Runtime 加载。

## 4.1 模块职责及内部组成

```mermaid
flowchart TD
E[Event Actor 转交事件] --> S[检查事件和来源]
S --> C{事件类别}
C -->|task| T[查找所有匹配的计算函数]
C -->|actor| M[查找匹配的消息构造函数]
T --> Q[创建任务并写入待调度队列]
M --> R[创建消息并写入回调队列]
```

**图 4.1　收到事件后，为什么有时创建任务，有时发送消息？**

沿图中两条分支读。输入数据写入后，`task` 类事件要求系统运行计算函数，触发模块会创建 `task_A`，等待调度器选进程。计算结果写入后，`actor` 类事件要求把结果交还给原业务进程，这次只生成回调消息。一次业务请求可以产生两条事件，却只执行一次计算。

数据池和调度器运行在两个独立 Pod 中。数据池在对象写成功后用 `objects` 决定发什么事件。调度器负责解释收到的事件。

## 4.2 app.json 加载、解析及合法性校验

```mermaid
flowchart TD
A[调度器读取 app.json] --> B{字段和规则是否合法}
B -->|否| C[报告错误字段并停止启动]
B -->|是| D[计算原始文件摘要]
D --> E[按类别和事件名整理 functions]
D --> F[按类别和事件名整理 messages]
```

**图 4.2　配置文件在什么时候变成可以查询的规则？**

`node1` 启动时读一次 `app.json`。如果某条函数规则没有合法的触发事件，就指出出错字段并停止启动。校验通过后，调度器按“事件类别和名称”分别整理函数规则、回调规则。之后收到 `data-a-ready` 时，可以直接查到要运行哪些函数，不必每次重新读文件。

`common/app` 检查重复键、未知类别、空触发条件、非法 SO 文件名或导出名、非正资源需求。同一规则不允许重复配置同一个事件。不同函数可以响应同一事件，顺序以[配置原件](../../config/app.json)为准。

## 4.3 Event Actor 与触发管理模块交互

```mermaid
sequenceDiagram
participant P as node1 数据池
participant U as node1 订阅协程
participant E as Event Actor
participant S as 触发模块
participant W as worker1
P->>U: EVENT
U->>E: 转交 EventDTO
E->>S: 调用 Stage
S->>S: 检查事件，生成 task_A 并入队
S-->>E: 已接收
E-->>U: 返回处理结果
U-->>P: 写回 EVENT_ACK
U->>W: 写操作返回，可以调度 task_A
```

**图 4.3　一条事件经过哪些处理，才会开始选进程？**

`node1` 的订阅协程从数据池接到 `EVENT`，交给 Event Actor。触发模块调用 `Stage`，找到匹配函数并把 `task_A` 放入待调度队列。此时数据池可以得到接收确认。等本次回复写操作返回，worker1 才把 `task_A` 交给调度器。若只看到 `EVENT_ACK`，还不能断定业务进程已经收到任务。

[stage.go](../../internal/node/stage.go) 的 `Stage` 校验应用、来源、事件名及对象引用，检查队列空间后写入。`worker` 再调用 `Schedule` 或 `deliver`。[node.go](../../internal/node/node.go) 的 `subscribe` 负责订阅连接。采用 MinIO 后不再使用本机共享内存对象的持有和续期操作。

## 4.4 Event → Function 映射机制

```mermaid
flowchart TD
E[task 类事件 data-a-ready] --> F[查找 functions 中的 trigger_events]
F --> M[读取 so_name 和 func_name]
M --> R[读取 CPU 和内存需求]
R --> T[创建 task_A]
```

**图 4.4　调度器怎样从一个事件名找到业务函数？**

收到 `task / data-a-ready` 后，调度器用类别和名称去匹配 `functions` 中的 `trigger_events`。命中哪条配置，就从那条配置读取 SO 名、导出函数名和资源需求。事件里携带的对象引用负责告诉函数去哪里读输入，配置规则负责决定用哪个函数处理它。

示例里 `EventDTO.type` 为 `data-a-ready`，`objs[0].type` 为 `SessionDataA`。前者是事件名，后者是对象类型。示例 SO 为 `libvoicetask.so`，导出名原样取自 `func_name`，不会把任务实例名当作导出名。

## 4.5 Event → Message 映射机制

```mermaid
flowchart TD
E[actor 类事件 data-b-ready] --> M[查询 messages]
M --> B[找到 NewResultNotify]
B --> I[生成 MessageID 并保留 Source]
I --> C[将消息交给回调模块]
```

**图 4.5　结果写入后，系统如何知道该通知谁？**

`task_A` 写出结果，数据池发来 `actor / data-b-ready`。调度器查 `messages` 找到消息构造函数 `NewResultNotify`，再从事件里的 `Source` 找到最初发起请求的业务进程。即使结果在 `node3` 产生，回调仍可送到 `node1`。新建的 `MessageID` 用于识别这次通知。

该回调不需要再次申请计算资源。消息构造函数在来源 Runtime 内执行，`attach_objs` 决定是否将引用一并交给业务 Actor，见[8. 业务消息路由与回调](08-message.md)。

## 4.6 Task 实例化与参数构建

```mermaid
flowchart TD
E[事件中的引用和业务来源] --> T[创建 task_A 的任务记录]
F[函数、SO 摘要及资源需求] --> T
N[本机节点身份和任务截止时间] --> T
T --> Q[生成 TaskID 并提交调度]
```

**图 4.6　任务创建时，哪些信息已经确定？**

图中三条线分别带来输入和来源、要运行的函数和资源需求，以及本次任务从哪里开始、何时截止。调度器把这些信息组成 `task_A`，并分配唯一编号。此时只知道要做什么，执行进程 `Target` 仍为空，因此 `task_A` 可以在本机运行，也可以转交给其他节点。

| 字段 | task_A 的取值来源 |
|---|---|
| TaskID、AppName | 新生成的唯一 ID 和已校验的应用名 |
| SoName、FuncName、ArtifactSHA256 | 匹配的规则和已登记的插件清单 |
| Resource | 示例申请 0.5 核、64 MiB，转换为 500m、67108864 字节 |
| Objs、Source | 复制事件中的引用及原业务进程身份，允许来源在远端 |
| Origin、VisitedNodes、HopCount | 若创建于 node1，初始路径只有 node1，跳数为 0 |
| Target、AttemptID | 选好本机执行进程后填 Target，跨节点转发时生成 AttemptID |

一次 Put 生成的事件带一个对象引用。任务结构保留引用数组，转发过程中不复制对象内容。

## 4.7 单事件触发多 Task

假设给 `data-a-ready` 增加第二个计算函数，两个函数各生成一个任务。

```mermaid
sequenceDiagram
participant G as 触发模块
participant Q as 待调度队列
participant A as worker1
participant B as worker2
G->>G: 查到两个符合条件的函数
G->>Q: 写入 task_A 和 task_B
Note over Q,B: 订阅协程的确认写操作已返回
par 处理第一项
Q->>A: task_A
A->>A: 为 task_A 选择进程
and 处理第二项
Q->>B: task_B
B->>B: 为 task_B 选择进程
end
```

**图 4.7　两个函数共用同一份输入，会不会互相等待？**

同一事件同时匹配两个函数时，触发模块创建 `task_A` 和 `task_B`，两个任务引用同一个输入对象。确认写操作返回后，worker1 和 worker2 可以各自提交一个任务。图中并排的两条路径表示两者没有先后依赖，`task_B` 可以先结束，也不会覆盖 `task_A` 的执行结果。

两个函数都必须在输入对象过期前读到数据。先完成的任务不会删除另一个任务仍要读取的对象。

## 4.8 Event ACK 及异常处理

```mermaid
flowchart TD
A{事件是否合法} -->|否| B[返回 INVALID_EVENT]
A -->|是| C{找到对应规则了吗}
C -->|否| D[记录一次未匹配，回复成功]
C -->|是| E{队列能放下全部新任务或消息吗}
E -->|否| F[全部拒绝，返回 STAGING_FULL]
E -->|是| G[全部写入，回复成功]
```

**图 4.8　为什么队列还空着一个位置，却要拒绝整条事件？**

假设事件匹配两个函数，待调度队列只剩一个空位。若只写入 `task_A`，数据池就无法从一次回复判断 `task_B` 有没有被遗漏。因此两个任务都不写入，返回 `STAGING_FULL`。另一条“没有匹配规则”的分支则表示本来就没有工作要做，记录一次未匹配后可以正常确认。

检查空位与写入期间，其他提交者不能抢占这些位置。没有匹配规则时 `missed` 加一。成功 ACK 仅说明事件处理完毕。写回复失败仍处理已入队的任务，数据池保留对象引用，禁止自动重新提交事件。

---

上一章　[3. 节点注册与发现管理模块](03-discovery.md)　｜　下一章　[5. 节点资源管理模块](05-resource.md)
