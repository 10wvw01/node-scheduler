# node-scheduler V2.0 · Runtime SDK

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 9.1–9.3 业务进程内的 SDK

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
Run --> Adapter[业务消息 Adapter]
Adapter --> Loader
```

*Runtime 在业务进程内管理插件、资源采集和 Worker，按任务绑定 DataSDK。*

```mermaid
sequenceDiagram
participant R as Runtime
participant P as Pool
participant N as Scheduler
participant L as Loader
R->>P: DP_HELLO
R->>N: NODE_HELLO
N-->>R: Required 与配置身份
R->>L: 按顺序检查全部 SO 和符号
L-->>R: 平台 签名 SHA256
R->>N: REGISTER_RUNTIME
N-->>R: RuntimeIdentity 和采样周期
```

*Runtime 根据调度器返回的清单校验全部函数，注册成功后取得进程身份。*

```mermaid
flowchart TD
A[清单条目] --> B{安全文件名与常规文件}
B -->|是| C[核对平台和 Go 构建条件]
C --> D[加载并缓存插件]
D --> E{导出函数类型匹配}
E -->|是| F[记录能力与摘要]
B -->|否| X[拒绝注册]
E -->|否| X
```

*加载器先检查文件和平台，再核对导出函数签名。任一项失败都会阻止注册。*

读取或加载任一条失败则不就绪。全量清单包括 messages 的构造器，Scheduler 仅核对元数据。

## 9.4–9.6 采样、二次准入和队列

采样线程与 Worker 解耦，周期和计算见 [资源管理](04-resource.md)。首个差分前禁止入队。

```mermaid
flowchart TD
A[按 TaskID 查询已有接收结果] --> B{新任务}
B -->|否| C[返回已有结果]
B -->|是| D{身份 截止 样本 函数均有效}
D -->|否| R[明确拒绝]
D -->|是| E{资源和队列原子检查}
E -->|不足| R
E -->|通过| Q[有界任务队列]
Q --> W1[Worker 1]
Q --> W2[Worker n]
```

*已有 TaskID 直接返回原接收结果。新任务通过二次准入后才进入有界队列。*

进程接收窗口取本地限制与全局剩余预算较小值。入队和已接受记录同时可见后回复。并行 Worker 不共享可变来源或输入缓存。队列满不阻塞发送端。

## 9.7–9.8 函数执行与状态反馈

```mermaid
sequenceDiagram
participant N as Scheduler
participant R as Runtime
participant W as Worker
participant P as DataSDK
N->>R: TaskEnvelope
R-->>N: Accepted
R->>W: 领取任务
W->>P: 创建绑定 Source 的 SDK
W->>W: 调用 TaskA 并捕获异常
W-->>R: error 或 nil
R->>N: TASK_STATUS 终态及 revision
R->>N: 下一轮资源报告反映释放
```

*Worker 用原始来源绑定 SDK。函数返回后，Runtime 依次报告任务终态和资源变化。*

执行错误和 panic 均进入失败终态。终态与采样乱序时按身份、任务和修订合并。Runtime 退出停止新准入，排空队列后注销。
