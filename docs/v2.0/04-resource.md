# node-scheduler V2.0 · 节点资源管理

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 5.1–5.2 两级视图

```mermaid
flowchart TD
P[Runtime 1] --> L[进程账本]
Q[Runtime 2] --> L
L --> S[本地进程选择]
L --> G[按配额组汇总]
G --> V[节点视图]
R[远端 Resource Actor 报告] --> V
V --> N[跨节点选择]
G --> B[广播本机快照]
```

*进程账本供本地选进程使用。汇总后的节点快照供其他节点选择转发目标。*

## 5.3–5.4 采集与上报

| 指标 | 采集者及来源 | 处理 |
|---|---|---|
| CPU 上限 | Runtime 读取本进程 cgroup v2 及祖先 cpu.max | quota/period ×1000m，有效上限取有限约束最小值 |
| CPU 使用 | Runtime 读取 cpu.stat 的 usage_usec | 两次增量除以同单位经过时间再乘 1000，首次不能算零使用 |
| 内存 | Runtime 读取 memory.max、memory.current | 有效上限与当前字节，保留父组约束 |
| 槽位 | Runtime 本地队列 | 容量、占用及未反映预占，只在进程层使用 |
| 配额组 | Runtime 上报节点内稳定组标识、父标识及计数器 | 同一共享限额只计一次，跨容器不能仅用相对根路径判同组 |

```mermaid
sequenceDiagram
participant P as Runtime采集器
participant L as Ledger
participant A as 汇总器
participant B as 其他节点
loop 每 100 ms
P->>P: 同步采集 CPU 内存 队列
P->>L: RESOURCE_REPORT 身份 序号 计数与承诺
L->>L: 校验身份和时效后合并
end
loop 每 1 s
A->>L: 读取一致快照
A->>A: 汇总并递增 sequence
A->>B: Resource.Report
end
```

*Runtime 每 100 ms 采样，调度器每秒汇总并广播一次，两个周期独立运行。*

## 5.5–5.6 可用量与共享组限幅

沿用 internal/resource 的框架预留 100m、128 MiB。两项独立以相同单位计算。

- 可用量 = max(0, 上限 − max(实测使用, 框架预留 + 已反映承诺) − 待反映预占)。
- 可用槽位 = max(0, 容量 − 已占位 − 待反映预占位)。
- 例如 2000m 上限，实测 600m，预留 100m，已反映 300m，待反映 200m，可用 1200m。观察到预占被报告纳入后原子转入已反映集合。

```mermaid
flowchart TD
A[冻结本轮进程样本] --> B[按限额组建树]
B --> C[独立组求和]
C --> D[父组实测及承诺只核算一次]
D --> E[取子组总余量与父组余量较小值]
E --> K{还有上层}
K -->|有| D
K -->|无| V[生成本节点报告]
```

*共享配额逐层限制可用量，防止多个进程把同一份父组资源重复计入。*

例如两个进程各自剩余 1200m，共享父组只剩 1500m，则发布 1500m。容量同样按父组上限截断。过期子项可用量归零，已知容量保留，缺少共享组有效计数则该组不贡献可用量。无有效资源时禁止选取该节点。

## 5.7–5.8 广播和更新

```mermaid
sequenceDiagram
participant A as 节点A
participant B as 节点B
participant C as 节点C
A->>B: 同一份 A 快照
A->>C: 同一份 A 快照
B->>A: B 的本机快照
C->>A: C 的本机快照
A->>A: 按 NodeID 替换有效条目
```

*每个节点只发自己的快照。接收方按 NodeID 更新对应记录。*

接收端先核对握手身份和 Epoch，再比较序号、检查数值，原子替换后刷新本地接收时间。乱序包不延长有效期。节点视图无 AvailableSlots。

## 5.9–5.10 预占、释放与时效

```mermaid
stateDiagram-v2
[*] --> Reserved: 进程账本复核
Reserved --> Released: 明确拒绝
Reserved --> Pending: 下发未知
Pending --> Accepted: 查询确认
Pending --> Released: 确认未接收
Reserved --> Accepted: 入队
Accepted --> Reflected: 报告已反映
Accepted --> Released: 提前终态
Reflected --> Released: 终态
Released --> [*]
```

*预占先从可用量中扣除。确认它已计入资源报告后，账本停止重复扣减。*

未知状态禁止立即释放并改投。按 TaskID 和执行身份幂等结算，进程失效时隔离其账本并核查未决工作。

```mermaid
stateDiagram-v2
[*] --> Fresh: 收到有效样本
Fresh --> Stale: 超过时效
Stale --> Fresh: 同实例新样本
Stale --> Offline: 失活
Offline --> Fresh: 重新注册并采样
```

*新报告可以恢复过期快照。离线实例必须先重新注册。*

进程样本超过 200 ms 不参与筛选，超过 1 s 标记离线。节点快照达到 3 s 过期，直接活跃达到 10 s 判离线。使用接收端单调时间。
