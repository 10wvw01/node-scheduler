# node-scheduler V2.0 · Runtime SDK

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

Runtime SDK 运行在业务进程里。它加载 SO、向本机调度器注册、定期上报资源，并在收到任务后再次核对资源，安排 worker 调用业务函数。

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

## 9.4–9.6 为什么 Runtime 收到任务后还要检查资源

调度器选定进程后，队列可能已被其他任务占满。Runtime 按收到任务时的实际情况决定能否入队。

采样线程与 Worker 解耦，周期和计算见 [资源管理](04-resource.md)。要有两次 CPU 采样才能算出使用率。在此之前暂不接收任务。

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

收到任务后，Runtime 在本地接收时限和任务剩余时间中取较短者。队列满就立即拒绝。任务入队并记下 TaskID 后才回复成功。每个 worker 独立保存来源信息和输入缓存。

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

执行错误和 panic 均进入失败终态。状态消息和资源报告可能先后颠倒。Runtime 和调度器核对进程身份、任务 ID 和状态版本号，忽略旧消息。Runtime 退出停止新准入，排空队列后注销。
