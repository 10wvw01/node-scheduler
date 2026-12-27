# node-scheduler V2.0 接口契约

[详细设计](design.md) · [接口契约](interfaces.md) · [数据结构定义](models.md)

设计基线为 main 的 0086b643。本文描述 V2.0 目标行为，现有 V1.0 程序尚未实现。

## Actor 适配层

```go
type Address struct { NodeID, ActorName string }
type Message interface { Kind() string }
type Handler func(context.Context, Message) (Message, error)
type ActorTransport interface {
    Register(string, Handler) error
    Start(context.Context) error
    Send(context.Context, Address, Message) error
    Request(context.Context, Address, Message) (Message, error)
    Stop(context.Context) error
}
```

先注册四个名称再启动。重复名称返回 DUPLICATE_ACTOR。Send 成功仅表示提交发送。Request 必须核验返回的 request_id、类型和发送实例。适配层将异步处理结果发回原请求方。超时不代表对方拒绝。首次注册通过配置地址建立临时路由，成功后以成员表解析。Proto.Actor Remote 使用命名 PID 和 Protobuf，优先锁定兼容 Go 1.24.13 的实测提交。

## 消息契约

远程使用 [数据结构](models.md) 中的 Envelope。所有请求都返回同一 request_id，失败带 code 和 detail。资源广播单向。除握手外均要求来源已注册、目标实例匹配。

| 接收方与请求 | 请求体 | 响应与语义 |
|---|---|---|
| Discovery.Register | MemberHello | RegisterAck，返回自身信息和成员线索。摘要冲突 INCOMPATIBLE，同名冲突 NODE_CONFLICT |
| Discovery.Sync | MemberHint 列表 | 对方已知 MemberHint 列表。新地址必须直接握手 |
| Resource.Report | ResourceReport | 无 ACK，错误代次、非法数值或非递增序号丢弃 |
| Task.Handoff | RemoteTask | HandoffAck(task_id,attempt_id,state,code)。记录去重项并成功进入调度队列后才回 TAKEN。明确 REJECTED 表示该尝试未接管 |
| Task.Resolve | task_id, attempt_id | 返回接管记录、下一跳或执行状态。NOT_FOUND 不能证明延迟请求不会到达 |
| Task.Accepted | TaskStatus | 源节点按 TaskID 确认已入队，回复 StatusAck(task_id,revision) |
| Task.Completed | TaskStatus | 最终执行者或调度失败节点直接发源节点，回复 StatusAck。可单独重送状态，禁止重送执行请求 |
| Task.Callback | Callback | 回传 MessageAck(message_id,code)，由源 Runtime 按 MessageID 去重并执行构造器 |

接管以 (TaskID, AttemptID) 缓存答复。同一 TaskID 已接管时禁止其它尝试再次入队，回 ALREADY_TAKEN 并查询。明确 BUSY 可改选下一节点并创建新 AttemptID。定义冲突、路径非法或超期直接终止。默认远程等待 500 ms，超时后每 100 ms 查原接收实例，直至明确或任务截止。截止仍未知记录 UNKNOWN 并告警，保留晚到终态处理能力。建议记录保留至截止后 10 分钟。

## 本地接口

| 调用 | 输入与输出 | 约束 |
|---|---|---|
| Stage | EventDTO → EventAck | 通过本地 event-actor。失败返回 INVALID_EVENT 或 STAGING_FULL。无匹配返回成功并记 missed |
| Schedule | RemoteTask → 调度状态 | 本地生成及远端接管共用同一入口 |
| ScheduleLocal | Task + 进程快照 → ACCEPTED / EXHAUSTED / UNKNOWN / FAILED | 仅 EXHAUSTED 进入跨节点选择 |
| ScheduleRemote | Task + 成员及资源快照 → TAKEN / EXHAUSTED / UNKNOWN / FAILED | 每次发送前复查目标实例，不持锁等待 |
| Aggregate / ApplyReport | 进程账本 → ResourceReport / 报告 → 更新结果 | 读者使用不可变快照 |
| NODE_HELLO / REGISTER_RUNTIME | 本地清单 → 能力、配额组及实例身份 | 继续使用 UDS，校验全量 SO |
| 本地下发 / TASK_RESOLVE | TaskEnvelope / TaskID → DispatchResult | 保留原有运行时准入。目标 RuntimeIdentity 和本地接收截止由执行节点生成，跨节点不得透传本地单调时间 |

Pool 的订阅和 ACK 见 [数据池接口](https://github.com/10wvw01/data-pool/blob/feature/v2.0/docs/v2.0/interfaces.md)。业务回调 ACK 仅确认消息处理，不能替代 Task.Completed。
