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

**图 3.1**　成员表只登记已经核实的节点。其他节点提供的地址仅用于发起联系，不能直接用来下发任务。

`internal/node/discovery` 管理地址、注册、成员同步和在线状态。Discovery Actor 负责传递请求和回复。

## 3.2 Seed Nodes 初始化机制

```mermaid
flowchart TD
D[node3 启动] --> A[连接种子 node1]
A --> B[取得 node2 的地址]
B --> C[node3 直接联系 node2]
C --> F[node3 与 node2 独立通信]
```

**图 3.2**　种子节点帮助新节点找到第一个联系人。node3 和 node2 注册成功后，通信无需经过 node1。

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

**图 3.3**　node3 先登记 node2 的身份。收到 node2 的资源报告后，才知道是否可以把任务发给它。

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

**图 3.4**　node1 从 node2 听说了 node3，仍要直接联系 node3。同步地址不会刷新 node3 的资源数据。

只对尚未建立直接联系的节点发起注册。已建立的连接在种子节点退出后仍可使用。

## 3.5 NodeMember 成员表维护

```mermaid
classDiagram
NodeMember "1" --> "1" NodeRef
NodeMember "1" --> "0..1" NodeResourceView
MemberHint --> NodeRef
MemberHello --> MemberHint
```

**图 3.5**　注册完成时已有成员记录，资源报告可能还没到。因此一个成员暂时可以没有可用的资源视图。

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

**图 3.6**　资源过期只暂停选择该节点。节点离线后要重新注册，再提供有效资源报告，才能恢复调度。

两个时间分别从最后一份有效资源报告、最后一次有效直接通信算起。成员同步成功可以证明对方在线，但无法说明还有多少资源。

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

**图 3.7**　node2 重启后序号重新从 1 开始。node1 先比较启动标识，再比较同一次启动内的序号，因此不会把旧数据当成新数据。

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

**图 3.8**　即使 node1 和 node2 都有同名函数，文件内容也可能不同。比较配置与插件摘要，可以在任务转发前发现版本差异。

Runtime 读取全部 SO，调度器按清单重算摘要。配置摘要使用 `app.json` 的原始字节，计算规则见[配置说明](../v2.0/configuration.md)。

---

上一章　[2. Actor 通信框架设计](02-actor.md)　｜　下一章　[4. Task触发管理模块](04-trigger.md)
