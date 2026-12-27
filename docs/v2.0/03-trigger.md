# node-scheduler V2.0 · 任务触发管理

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

调度器收到 `data-a-ready` 时，需要知道该执行哪个函数、使用哪个 SO、申请多少资源。任务触发模块从 `app.json` 查出这些信息并创建任务。至于在哪个进程执行，由[调度模块](05-scheduler.md)决定。

## 4.1 两个 Pod 各负责哪一步

| 所在位置 | 收到什么 | 使用的规则 | 产生什么 |
|---|---|---|---|
| Data Pool Pod | 写入成功的 `SessionDataA` | `objects` | 发给本机调度器的 `task / data-a-ready` 事件 |
| Node Scheduler Pod | 事件名、类别、对象引用和来源 | `functions` 或 `messages` | 待调度任务或回调消息 |

两个 Pod 各自读取同一版本的配置，进程之间通过 UDS 传递事件。对象类型如何转换成事件见[数据池设计第 9–10 节](https://github.com/10wvw01/data-pool/blob/feature/v2.0/docs/v2.0/design.md)。

## 4.2 调度器如何加载规则

```mermaid
flowchart TD
A[调度器读取 app.json] --> B{配置是否合法}
B -->|否| C[报告出错字段并停止启动]
B -->|是| D[计算配置摘要]
D --> E[按事件类别和名称整理规则]
E --> F[task 类事件对应哪些函数]
E --> G[actor 类事件对应哪些消息构造函数]
```

*调度器在启动时准备好两张查询表。收到事件后，按类别和名称查找对应规则。*

`common/app` 检查重复键、未知类别、空触发条件、非法 SO 文件名或导出名、非正资源需求。同一个函数不能重复配置同一个事件，多个函数可以响应同一事件。规则按配置顺序保存，运行期间只读。

## 4.3 stage.go 做什么，何时回复事件

[stage.go](../../internal/node/stage.go) 中的 `Stager.Stage` 检查事件，找到所有符合条件的规则，为每条规则创建一项工作。`worker` 从队列取出任务交给 `Schedule`，或把消息交给 `deliver`。写回 ACK 的是 [node.go](../../internal/node/node.go) 中处理订阅连接的 `subscribe`。

```mermaid
sequenceDiagram
participant P as Data Pool
participant N as 调度器的订阅协程
participant E as Event Actor
participant G as 任务触发模块
participant W as worker
P->>N: EVENT
N->>E: 转交 EventDTO
E->>G: Stage
G->>G: 检查事件，查找所有符合条件的规则
G->>G: 确认队列放得下，再写入全部任务或消息
G-->>E: 接收成功
E-->>N: 返回处理结果
N-->>P: 写回 EVENT_ACK
N->>W: 写操作已返回，开始调度或投递消息
```

*成功回复只说明调度器已处理这条事件。函数是否执行成功、业务是否收到结果，需要分别查看任务状态和消息确认。*

现有 V1.0 代码通过 `OBJECT_RETAIN` 暂时保留共享内存对象，`settle` 负责续期和释放。V2.0 改为 MinIO 按有效期清理，移除这部分逻辑和 `PoolEpoch` 校验。任务和回调都必须在对象过期前读完输入。

## 4.4–4.6 事件中的字段怎样变成任务或消息

```mermaid
flowchart TD
E[收到事件] --> C{事件类别}
C -->|task| T[用 data-a-ready 查询 functions]
T --> A[找到 libvoicetask.so 中的 TaskA]
A --> S[创建 TaskID 并写入资源需求和对象引用]
S --> Q[放入待调度队列]
C -->|actor| M[用 data-b-ready 查询 messages]
M --> B[找到 NewResultNotify 和回调参数]
B --> R[创建 MessageID 并保留来源进程信息]
R --> V[放入消息队列]
```

*输入事件触发计算，结果事件触发回调。调度器只记录函数名，业务进程负责加载 SO。*

- 校验 `AppName`、`Source` 和对象引用。`EventDTO.type` 是事件名，`objs[0].type` 是对象类型，两者要符合配置。远程来源进程无需在本机注册。
- 新任务保存函数和 SO 摘要、资源需求、引用及来源。创建任务的节点记为 `Origin`，选好进程后才填写 `Target`。
- 消息保留 `Source`，由原业务进程执行构造函数，不参加计算任务的资源打分。

## 4.7 一个事件同时触发两个函数

假设在示例配置中再增加一个函数，让 F1、F2 都响应 `data-a-ready`。调度器会创建两个不同的 TaskID。

```mermaid
sequenceDiagram
participant G as 任务触发模块
participant Q as 待调度队列
participant A as worker1
participant B as worker2
G->>G: 查到 F1 和 F2
G->>Q: 加入任务 1 和任务 2
Note over Q,B: 订阅协程写回 ACK 的操作返回后
par 调度 F1
Q->>A: 任务 1
A->>A: 为 F1 选择执行位置
and 调度 F2
Q->>B: 任务 2
B->>B: 为 F2 选择执行位置
end
```

*两个任务读取同一份输入，各自选择执行进程、记录结果。图中 worker1 和 worker2 是调度协程，实际业务函数由 Runtime 执行。*

## 4.8 队列只剩一个位置，能否接收两个任务

不能。若一条事件要生成两个任务，就需要待调度队列同时空出两个位置。只剩一个位置时，两项都不写入，避免只触发 F1、漏掉 F2。

```mermaid
flowchart TD
V{事件有效吗} -->|否| I[拒绝并返回 INVALID_EVENT]
V -->|是| M{有符合条件的规则吗}
M -->|否| N[记录一次未匹配并回复成功]
M -->|是| Q{队列空位够放下所有新任务或消息吗}
Q -->|否| B[全部拒绝并返回 STAGING_FULL]
Q -->|是| A[全部写入并回复接收成功]
```

*检查的是调度器自己的待调度队列或消息队列。业务进程的执行队列在选进程时另行检查。*

检查空位和写入期间，其他提交者不能占走这些位置。无匹配时 `missed` 加一。写 ACK 失败不会撤回已接收的工作，也不会重新创建任务。
