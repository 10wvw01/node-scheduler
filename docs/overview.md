# node-scheduler V1.0 · 概要设计

[仓库首页](../README.md) · [概要设计](overview.md) · [详细设计](design.md) · [使用说明](usage.md)

## 1. 设计目标与边界

Node 在单台 Linux 服务器上把数据就绪事件转换成计算任务或 Actor 消息请求。调度进程只接触规则、引用、身份、资源和状态。业务 SO、对象内容和用户代码都留在 Business Pod。

本仓交付三个部分。区分代码归属和运行位置，可以解释为什么仓库里有插件加载器，但 Node Pod 不需要 SO。

| 交付物 | 运行位置 | 职责 |
|---|---|---|
| [node-scheduler](../cmd/node-scheduler/main.go) | Node Pod | 订阅、建任务、准入、打分、路由、结算 |
| [Runtime SDK](../pkg/runtime/runtime.go) | 业务进程内 | 注册、采样、复核资源、排队、执行、消息回调 |
| [common](../common/go.mod) | 独立 Go Module，编入使用方 | 配置解析、共享类型、资源和 IPC 契约 |

## 2. 组件关系

```mermaid
flowchart TD
  P["Data Pool"] -->|Event 与 ObjRef| T["Node 触发匹配"]
  T -->|task| S["调度器"]
  T -->|actor| M["按来源进程路由"]
  R["资源账本"] --> S
  S -->|Task| W["Runtime 队列与 Worker"]
  M -->|构造请求| A["Runtime 消息适配器"]
  W -->|状态与资源| R
  W --> F["业务 SO"]
  A --> F
  A --> H["Actor"]
  F -->|DataSDK| P
```

[app.json](../config/app.json) 由本仓维护。部署工具复制同一文件给 Pool 和 Node。Pool 用 objects 把对象类型映射到事件，Node 用 functions 和 messages 匹配事件。Runtime 从 Node 获得所需函数清单，无需解析整份配置。

## 3. 两条执行路径

| 输入示例 | Node 决策 | Runtime 动作 |
|---|---|---|
| task / data-a-ready | 创建 TaskA，检查资源，选择进程并预占 | Worker 用输入引用读数据，执行 TaskA |
| actor / data-b-ready | 依据来源 ProcessID 查找就绪进程 | 调用 NewResultNotify，向 Actor 投递本地消息 |

计算任务可按规则扇出。消息请求沿来源身份返回，不参加计算任务的候选打分。V1.0 验收规模为单业务进程，因此多候选策略主要由单测覆盖。

## 4. 故障边界

Node 的资源视图、路由表和待结算记录驻留内存。重启后重新订阅并重新注册，旧身份不可直接复用。订阅确认只保证本次暂存处理结束。任务接收、执行成功和 Actor 回调成功分别由不同记录证明。系统不提供跨重启的持久化重放或端到端恰好一次保证。

联调入口见 [business 使用说明](https://github.com/10wvw01/business/blob/main/docs/usage.md)，对象生命周期见 [数据池详细设计](https://github.com/10wvw01/data-pool/blob/main/docs/design.md)。
