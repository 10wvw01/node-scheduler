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

**图 4.1**　同一条事件按类别走一条路径。计算任务要选择执行进程，回调消息直接查找原业务进程。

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

**图 4.2**　调度器启动时分别整理计算函数和消息构造函数的触发条件。运行期间收到事件，直接按类别和名称查找。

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

**图 4.3**　订阅协程负责向数据池写回复，worker1 负责开始调度。先写回复，可以避免 task_A 在输入事件还没回复时就产生下一条通知。

[stage.go](../../internal/node/stage.go) 的 `Stage` 校验应用、来源、事件名及对象引用，检查队列空间后写入。`worker` 再调用 `Schedule` 或 `deliver`。[node.go](../../internal/node/node.go) 的 `subscribe` 负责订阅连接。采用 MinIO 后不再使用本机共享内存对象的持有和续期操作。

## 4.4 Event → Function 映射机制

```mermaid
flowchart TD
E[task 类事件 data-a-ready] --> F[查找 functions 中的 trigger_events]
F --> M[读取 so_name 和 func_name]
M --> R[读取 CPU 和内存需求]
R --> T[创建 task_A]
```

**图 4.4**　事件只说明数据已经就绪。调度器查到匹配的函数后，才知道 task_A 需要哪个 SO、哪个导出函数以及多少资源。

示例里 `EventDTO.type` 为 `data-a-ready`，`objs[0].type` 为 `SessionDataA`。前者是事件名，后者是对象类型。示例 SO 为 `libvoicetask.so`，导出名原样取自 `func_name`，不会把任务实例名当作导出名。

## 4.5 Event → Message 映射机制

```mermaid
flowchart TD
E[actor 类事件 data-b-ready] --> M[查询 messages]
M --> B[找到 NewResultNotify]
B --> I[生成 MessageID 并保留 Source]
I --> C[将消息交给回调模块]
```

**图 4.5**　task_A 写入结果后产生 data-b-ready。调度器根据 messages 创建一条回调消息，无需再分配计算资源。

`attach_objs` 决定最终传给业务 Actor 的消息是否附带结果引用。消息构造函数在来源 Runtime 内执行，见[8. 业务消息路由与回调](08-message.md)。

## 4.6 Task 实例化与参数构建

```mermaid
flowchart TD
E[事件中的引用和业务来源] --> T[创建 task_A 的任务记录]
F[函数、SO 摘要及资源需求] --> T
N[本机节点身份和任务截止时间] --> T
T --> Q[生成 TaskID 并提交调度]
```

**图 4.6**　创建时已确定要执行的函数和输入对象，尚未选择业务进程。调度器选定进程后才填写 Target。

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

**图 4.7**　task_A 与 task_B 读取同一个输入对象，但各有自己的 TaskID 和执行结果。worker1 和 worker2 可以分别调度它们。

两个任务的完成顺序没有约束。业务函数读取输入时，对象仍须在 MinIO 的有效期内。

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

**图 4.8**　若要创建 task_A 和 task_B，但队列只剩一个位置，两项都不写入。这样能避免一个函数被触发、另一个函数被遗漏。

检查空位与写入期间，其他提交者不能抢占这些位置。没有匹配规则时 `missed` 加一。成功 ACK 仅说明事件处理完毕。写回复失败仍处理已入队的任务，数据池保留对象引用，禁止自动重新提交事件。

---

上一章　[3. 节点注册与发现管理模块](03-discovery.md)　｜　下一章　[5. 节点资源管理模块](05-resource.md)
