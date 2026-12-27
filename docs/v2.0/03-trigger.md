# node-scheduler V2.0 · 任务触发管理

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 4.1–4.2 规则加载

```mermaid
flowchart TD
A[app.json 原始字节] --> B[检查重复键及字段]
B --> C{对象 事件 函数 资源合法}
C -->|否| D[拒绝启动并定位字段]
C -->|是| E[建立只读索引并计算摘要]
E --> P[Pool 按对象类型索引]
E --> S[Stager 按类别和事件名索引]
```

*Pool 和调度器读取同一份配置，分别按对象类型和事件建立索引。*

common/app 统一解析。拒绝未知类别、空触发项、不安全 SO 文件名、非法导出名、非正资源需求和同一规则重复事件。不同函数可共享事件。配置按部署版本只读，启动时生成索引，保留配置顺序。

## 4.3 Event 处理与 ACK

```mermaid
sequenceDiagram
participant P as Pool
participant E as EventActor
participant G as Stager
participant Q as 工作队列
P->>E: 经订阅桥投递 EVENT
E->>G: Stage
G->>G: 校验来源与引用并计算匹配数
G->>Q: 整批入队并关闭放行门
G-->>E: 暂存成功
E-->>P: 经订阅桥写 EVENT_ACK
E->>Q: 写尝试结束后放行
```

*ACK 表示整批工作已暂存。即使响应在写回时丢失，已暂存的工作仍会放行。*

## 4.4–4.6 映射与实例化

```mermaid
flowchart TD
A[SessionDataA] --> E[task / data-a-ready]
E --> T[libvoicetask.so / TaskA]
T --> I[生成 TaskID 和资源需求]
I --> S[Schedule]
B[ResultDataB] --> R[actor / data-b-ready]
R --> M[NewResultNotify]
M --> W[生成 MessageID 与来源路由]
W --> H[MESSAGE_DELIVER]
```

*输入事件生成计算任务，结果事件生成回调消息。两条路径分别使用 TaskID 和 MessageID。*

EventDTO.type 是事件名，objs[0].type 是对象类型。核验应用、Source 格式及引用与 objects 配置的一致性。远程来源不要求在本节点注册。每项 Task 复制引用、Source、函数及 SO 摘要，Origin 取创建任务的当前节点，Target 暂空。消息路径不申请计算任务资源。

## 4.7–4.8 扇出与失败

```mermaid
sequenceDiagram
participant G as Stager
participant Q as 任务队列
participant A as 调度工作者一
participant B as 调度工作者二
G->>G: 同一事件匹配 F1 和 F2
G->>Q: 原子暂存两项并共享只读引用
G->>Q: ACK 写尝试结束
par 两项独立调度
Q->>A: TaskID 1
and
Q->>B: TaskID 2
end
```

*同一事件命中两个函数时，两项任务共享输入引用，各自独立调度和结算。*

```mermaid
flowchart TD
V{校验通过} -->|否| I[INVALID_EVENT]
V -->|是| M{匹配数为零}
M -->|是| N[增加 missed 并成功 ACK]
M -->|否| Q{整批容量足够}
Q -->|否| B[STAGING_FULL 整批拒绝]
Q -->|是| A[暂存并尝试 ACK]
A --> F[即使写失败也放行一次]
```

*没有匹配规则时正常确认。队列空间不足时整批拒绝，避免只执行部分函数。*

将本地暂存、ACK 和执行分别记录。已有工作不得因 ACK 丢失再次 Stage。V2.0 无 OBJECT_RETAIN，扇出耗时需在对象 TTL 内。
