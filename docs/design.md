# node-scheduler V1.0 · 详细设计

[仓库首页](../README.md) · [概要设计](overview.md) · [详细设计](design.md) · [使用说明](usage.md)

## 1. 启动、配置与注册

[Node.New 和 Node.Run](../internal/node/node.go) 加载应用并启动 UDS 服务。共享解析器 [app.Load](../common/app/app.go) 检查重复键、字段、触发类别、资源和导出名称，按原文件字节计算 SHA-256。因此相同语义的两份 JSON 也可能因空格不同而无法订阅。

```mermaid
sequenceDiagram
  participant D as Pool
  participant N as Node
  participant R as Runtime
  N->>D: DP_HELLO 和 SUBSCRIBE_EVENTS
  D-->>N: 应用、配置摘要、Pool Epoch
  R->>D: DP_HELLO 获取应用名
  R->>N: NODE_HELLO
  N-->>R: Ready、Scheduler Epoch、函数清单
  R->>R: 校验 SO、符号、签名和摘要
  R->>N: REGISTER_RUNTIME 携带能力和端点
  N-->>R: RuntimeIdentity
  R->>N: RESOURCE_REPORT
```

- [Runtime.Register](../internal/runtime/runtime.go) 按 functions、messages 顺序调用 [Loader.Lookup](../internal/platform/pluginloader/loader.go)。文件必须是安全文件名指向的常规文件，检查 ELF、Go 版本和符号类型。进程内缓存加载结果。
- Node 检查平台、端点、队列容量和能力清单。清单必须按顺序完整匹配，每个摘要为 64 位十六进制字符，同一 SO 的摘要一致。Node 不读取文件，无法独立证明业务代码可信。
- [Ledger.Register](../internal/node/noderesource/ledger.go) 分配 SchedulerEpoch、RuntimeID、ProcessID 三元身份。source 是逻辑 RuntimeID，ProcessID 为注册分配的字符串，和 Linux 数字 PID 分开使用。

## 2. 触发与所有权交接

[Stager.Stage](../internal/node/stage.go) 检查应用、类别、事件类型、来源及单个 ObjRef 的 ID、类型和 Pool Epoch。遍历对应配置，按 category 与 type 精确匹配。每条匹配规则生成一项工作，无匹配则增加 missed 计数并正常结束。

1. 先检查整批容量，默认任务和消息各 128 项。空间不足返回 `STAGING_FULL`。
2. 对每项请求 `OBJECT_RETAIN`，初始租期一分钟。任一失败则释放已尝试的持有，整批不入队。
3. 工作者等待 gate。订阅协程尝试写回 `EVENT_ACK` 后打开 gate，即使写 ACK 出错也可能已有工作开始执行。生产者看到通知失败时不能据此断言下游没运行。
4. 任务进入待结算集合，消息在投递结束后释放。结算循环每 20 ms 检查，剩余租期小于 30 秒时尝试续租。

## 3. 资源视图与调度算法

[采集器](../internal/platform/resourceprobe/probe.go) 沿 cgroup v2 层级读取 cpu.max 和 memory.max 的有效上限，使用 cpu.stat 的增量和 memory.current 估算用量。首次无差分样本。Runtime 每 100 ms 采样，Node 将超过 200 ms 的样本视为陈旧，超过 1 s 未更新的进程视为离线。

[准入策略](../internal/resource/policy.go) 对 CPU 和内存分别计算，CPU 用毫核，内存用字节。

```text
可用量 = max(0, 上限 − max(实测使用量, 框架预留 + 已反映承诺量) − 待反映预占量)
可用队列位 = max(0, 队列上限 − 已用位 − 待反映预占位)
```

框架预留 100m CPU 和 128 MiB。TaskA 申请 500m、64 MiB 和一个队列位。若可用 1500m、256 MiB 且有空位，[默认评分](../internal/node/scheduler/scoring/score.go) 为 min(1500/500, 256/64) = 3。

[Schedule](../internal/node/scheduler/schedule.go) 依次检查 READY、平台、CPU、内存和队列。按得分降序，同分组先按 ProcessID 排序，再按函数游标轮换。预占时复核资源。Runtime 收到任务后再次检查身份、截止时间、样本、资源与队列，接受后才入队。

| 结果 | 处理 |
|---|---|
| 明确拒绝 | 账本允许重选时继续尝试候选，耗尽则 NO_RESOURCE |
| 下发超时或响应不可信 | 记录 DISPATCH_UNKNOWN，Reconcile 每 100 ms 对不确定任务查询 TASK_RESOLVE，不直接重发 |
| 已入队 | 由 TASK_STATUS、资源上报或查询结果合并状态，按修订号防止倒退 |
| 终态 | 释放资源预占，结算对象持有 |

默认下发超时为 100 ms，接收截止窗口为 500 ms。两者的差值允许出现发送方已超时、接收方仍可能接收的情况。

## 4. 消息与 Runtime API

[MessageWire](../common/ipc/wire.go) 携带 MessageID、应用、来源、SO、函数、摘要、事件及引用。Node 按来源查找 READY 路由。Runtime 的 [Adapter](../internal/runtime/actor.go) 按 MessageID 合并并发重复请求，并缓存处理结果。默认缓存时间 10 分钟，上限 10000 条。该缓存只在当前进程有效。

构造器始终能读取输入引用。`attach_objs=false` 只影响 Actor 最终收到的 Objs。构造失败、构造器 panic 和 Actor panic 分别产生 MESSAGE_BUILD_FAILED、BUILDER_PANIC、ACTOR_PANIC。成功路径依次调用 OnMessage 和 Completed。

[Runtime SDK](../pkg/runtime/runtime.go) 的 Run 接受 context 和 Actor 实现。Bind 绑定当前 SDK，Run 回调获取 SDK 时可能因尚未就绪返回 nil。接口别名和插件签名见 [taskapi](../pkg/taskapi/task.go)。
