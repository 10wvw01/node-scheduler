# 3. 节点注册与发现管理模块

池化调度系统 V2.1 · Node Scheduler 详细设计　｜　[返回总目录](01-overview.md)

节点注册与发现模块负责维护一张可信的节点名单。它记录每个节点的地址、当前启动标识和业务版本。能否接收某个任务，还要由资源管理和调度模块判断。

## 3.1 模块职责及内部组成

```mermaid
flowchart TD
A[配置中的节点地址] --> B[发现待联系的节点]
C[其他节点返回的地址] --> B
B --> D[直接联系并校验身份]
D --> E[更新成员表]
E --> F[向资源模块提供广播地址]
G[检查最近联系时间] --> E
```

**图 3.1　为什么知道地址后还要联系对方？**

`node1` 可以从配置或其他节点的回复里得到 `node2` 的地址。这个地址可能已经过期，因此 `node1` 要先直接联系 `node2`，核对身份和业务版本。确认成功后才把它加入成员表，资源模块也才知道应当向哪个地址发送本机报告。

`internal/node/discovery` 管理地址、注册、成员同步和在线状态。Discovery Actor 负责传递请求和回复。

## 3.2 Seed Nodes 初始化机制

```mermaid
flowchart TD
D[node3 启动] --> A[连接种子 node1]
A --> B[取得 node2 的地址]
B --> C[node3 直接联系 node2]
C --> F[node3 与 node2 独立通信]
```

**图 3.2　种子节点会不会成为所有任务的中转站？**

假设 `node3` 启动时只知道 `node1` 的地址。它先联系 `node1`，得知 `node2` 在哪里，再与 `node2` 直接建立联系。之后 `node3` 可以直接把 `task_A` 发给 `node2`。即使 `node1` 暂时离线，已经互相注册的另外两个节点仍能通信。

`cluster.json` 中的 `auto` 模式使用 `seed_nodes`，首个节点可以只配置自身。`static` 模式只联系 `peers` 中列出的地址，不采纳其他来源的新地址。

## 3.3 节点自动注册机制

```mermaid
sequenceDiagram
participant C as node3
participant A as node1
participant B as node2
C->>A: Register 身份、地址和版本摘要
A-->>C: RegisterAck 返回自身信息及 node2 地址
C->>B: Register 直接确认 node2 身份
B-->>C: RegisterAck
B->>C: 首份有效 Resource.Report
```

**图 3.3　注册成功后为什么还要等第一份资源报告？**

`node3` 先通过 `node1` 取得 `node2` 的地址，再单独向 `node2` 注册。收到 `RegisterAck` 时，`node3` 能确认对方是谁以及如何联系它，却还不知道对方目前有多少 CPU 和内存。收到有效的 `Resource.Report` 后，`node3` 才能计算可用率并判断 `node2` 是否能参加筛选。

新节点公布的地址必须能从其他节点直接访问。同一个运行实例重复注册时复用原记录，保留已接收的最大资源报告序号。

## 3.4 成员列表交换及同步机制

```mermaid
sequenceDiagram
participant A as node1
participant B as node2
participant C as node3
loop 默认每 5 秒
A->>B: Discovery.Sync 交换已知地址
B-->>A: 返回成员地址列表
end
A->>A: 发现本地缺少 node3
A->>C: Discovery.Register
C-->>A: 返回自己的注册信息
```

**图 3.4　已经注册过，为什么还要每五秒交换一次名单？**

假设 `node1` 和 `node2` 已经互相认识，后来 `node3` 只联系了 `node2`。下一次同步时，`node1` 从 `node2` 返回的名单中发现 `node3`，便主动发起注册。这样新节点只需先联系一个已知地址，其他节点也有机会发现它，不用逐台改配置。

收到重复地址时，已有直接联系的节点无需重新注册。名单同步也不会刷新其他节点的资源报告。

## 3.5 NodeMember 成员表维护

```mermaid
classDiagram
NodeMember "1" --> "1" NodeRef
NodeMember "1" --> "0..1" NodeResourceView
MemberHint --> NodeRef
MemberHello --> MemberHint
```

**图 3.5　成员表里为什么可能有节点，却没有它的资源数据？**

`MemberHint` 提供可尝试联系的地址，`MemberHello` 带来对方的应用和版本信息。验证通过后才建立 `NodeMember`。图中 `0..1` 表示这条成员记录可以暂时没有资源报告，收到后也只保留当前实例最新的一份。看到节点已注册，不能据此认定它有空闲资源。

| 字段 | 含义与维护方式 |
|---|---|
| Node.NodeID | 稳定的节点名，例如 node2，用作成员表索引 |
| Node.Epoch | 调度器本次启动生成的 UUID |
| ActorAddress | 对方公布的可达地址 |
| AppName、ConfigDigest、ManifestDigest | 应用名、配置摘要和插件清单摘要 |
| Status、LastSeen | 成员状态和本机最近一次直接收到有效消息的时间 |

成员表和资源表通过 NodeID 与 Epoch 对应。`LastSeen` 不随其他节点转述的信息更新。

## 3.6 节点上线、离线、恢复机制

```mermaid
flowchart TD
A[发现地址] --> B[直接注册成功]
B --> C[收到有效资源报告]
C -->|3 秒没有新报告| D[暂停分配任务]
D -->|同一实例发来新报告| C
D -->|10 秒没有直接联系| E[标记离线]
B -->|10 秒没有直接联系| E
E -->|重新注册| B
```

**图 3.6　三秒没有资源报告和十秒没有联系有什么区别？**

假设 `node2` 最后一次在第 0 秒上报资源。到第 3 秒仍没有新报告，`node1` 就暂停向它派发任务。若第 5 秒双方还能同步成员名单，说明 `node2` 仍在线，只是负载未知。只有连续 10 秒没有直接收到有效消息，`node1` 才判定它离线，恢复时需要重新注册。

两个计时起点不同。若最后一份资源报告在第 0 秒，最后一次直接通信在第 5 秒，此后再无消息，则第 3 秒暂停调度，第 15 秒标记离线。

## 3.7 Epoch 与消息乱序处理

```mermaid
sequenceDiagram
participant B as node2
participant A as node1
B->>A: 启动标识 X，报告序号 100
A->>A: node2 离线
B->>A: 重启后使用标识 Y 注册
A->>A: 删除 X 对应的旧资源记录
B->>A: 启动标识 Y，报告序号 1
B->>A: 迟到的旧报告，标识 X，序号 101
A->>A: 丢弃旧报告
```

**图 3.7　序号 101 为什么会比序号 1 更旧？**

`node2` 重启前使用启动标识 X，重启后改用 Y，报告序号也从 1 重新开始。`node1` 确认 Y 注册后，只接收 Y 的数据。即使 X 的第 101 份报告很晚才送到，它也属于已经退出的实例，不能覆盖 Y 的第 1 份报告。

若原实例仍在线，拒绝使用同一 NodeID 的新实例。新实例注册成功也不会自动接手旧任务。

## 3.8 配置及 SO 一致性校验

```mermaid
flowchart TD
A[收到注册请求] --> B{版本、身份和应用匹配吗}
B -->|否| R[拒绝注册并说明原因]
B -->|是| C{配置和插件摘要都相同吗}
C -->|否| X[返回 INCOMPATIBLE]
C -->|是| D{同名的其他实例仍在线吗}
D -->|是| Y[返回 NODE_CONFLICT]
D -->|否| E[更新成员表并等待资源报告]
```

**图 3.8　哪两种情况必须阻止节点加入？**

即使 `node1` 和 `node2` 都有同名函数，配置或 SO 文件内容不同，执行结果也可能不同，所以版本校验失败会返回 `INCOMPATIBLE`。另一条拒绝路径处理的是两个运行实例同时声称自己是 `node2`，此时返回 `NODE_CONFLICT`，避免把同一节点的任务发给错误的实例。

Runtime 读取全部 SO，调度器按清单重算摘要。配置摘要使用 `app.json` 的原始字节，计算规则见[配置说明](../v2.0/configuration.md)。

---

上一章　[2. Actor 通信框架设计](02-actor.md)　｜　下一章　[4. Task触发管理模块](04-trigger.md)
