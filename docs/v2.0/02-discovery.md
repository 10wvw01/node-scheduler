# node-scheduler V2.0 · 节点注册与发现

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

## 3.1–3.2 成员管理与种子

```mermaid
flowchart TD
D[新节点 D] -->|首次握手| A[种子 A]
A -->|地址线索| H[已知 B 和 C]
H --> D
D -->|直接注册| B[节点 B]
D -->|直接注册| C[节点 C]
B <-->|同步| C
```

*D 从种子 A 获取地址后，直接联系 B、C。后续通信无需经过 A。*

internal/node/discovery 管理种子、直连握手、成员同步和失活检测。种子退出不影响已有对端。static 模式不采纳列表中的未知地址。

## 3.3–3.5 节点注册和同步

```mermaid
sequenceDiagram
participant D as 新节点
participant A as 种子
participant B as 已知对端
D->>A: Register 身份 地址 双摘要
A-->>D: RegisterAck 包含 B
D->>B: Register
B-->>D: RegisterAck
loop 每 5 秒
D->>A: Sync 本地已知地址
A-->>D: 返回成员线索
D->>D: 去重并发现缺少的直连
end
B->>D: 首份有效 Resource.Report
```

*周期同步只补充地址。D 收到 B 的有效资源报告后，才会考虑向 B 下发任务。*

```mermaid
classDiagram
NodeMember "1" --> "1" NodeRef
NodeMember "1" --> "0..1" NodeResourceView
MemberHint --> NodeRef
MemberHello --> MemberHint
```

*每个成员最多关联一份当前资源快照。刚注册的节点可以暂时没有快照。*

成员表键为 NodeID，快照识别键为 NodeID、Epoch。只有已确认实例能刷新其直接活跃时间。回复中的成员线索不建立调度资格。节点规模为 N 时每秒资源广播总量为 N×(N−1) 条，样机面向小规模集群。

## 3.6–3.7 离线与重启

```mermaid
stateDiagram-v2
[*] --> Discovered
Discovered --> Registered: 直接握手成功
Registered --> Ready: 首个有效报告
Ready --> Stale: 资源过期
Stale --> Ready: 新报告
Stale --> Offline: 直接活跃超时
Registered --> Offline: 直接活跃超时
Offline --> Registered: 重新握手
Discovered --> Rejected: 摘要冲突
```

*快照过期即暂停调度。节点离线后，恢复调度还需要重新注册。*

```mermaid
sequenceDiagram
participant A as 节点A
participant B as 节点B
B->>A: Epoch X 序号 100
A->>A: 3 秒无报告停止选取
A->>A: 10 秒无直接活跃转离线
B->>A: 新 Epoch Y 重新握手
A->>A: 置换实例并删除 X 快照
B->>A: Epoch Y 序号 1
B->>A: 延迟的 Epoch X 序号 101
A->>A: 丢弃旧代次
```

*B 重启后，A 接受新实例 Y 的首份报告，丢弃旧实例 X 迟到的高序号报告。*

旧实例仍在线时拒绝同名新实例。资源过期与成员离线分别计时，Sync 成功不能使过期资源重新可用。成员替换不把旧任务自动迁移到新进程。

## 3.8 兼容性校验

```mermaid
flowchart TD
H[收到直连握手] --> I{协议与来源匹配}
I -->|否| R[拒绝]
I -->|是| D{应用和两项摘要一致}
D -->|否| X[INCOMPATIBLE]
D -->|是| K{同名活跃实例冲突}
K -->|是| N[NODE_CONFLICT]
K -->|否| U[更新成员并等待快照]
```

*握手同时检查身份、应用和 SO 摘要，避免将任务交给版本不一致的节点。*

摘要计算见 [配置](configuration.md)。重新连接已在线同实例时允许幂等注册，不能重置已接收的最大序号。
