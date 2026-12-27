# node-scheduler V2.0 · 数据结构定义

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

本章按处理顺序列出接口传递的数据。`EventDTO` 说明什么数据已经就绪，`RemoteTask` 说明要执行哪个函数，`TaskStatus` 记录执行结果，`Callback` 让原业务进程收到通知。

## 三仓共享定义

以 node-scheduler/common/model 和 common/ipc 为共享类型发布位置。下列为 V2.0 目标类型。字段按表中顺序对应 消息里的 snake_case 字段名，标识符为非空字符串。

```go
type ObjRef struct {
    Bucket string    // bucket
    ObjectKey string // object_key
    Type string      // type，登记的 Go 类型名
}
type NodeRef struct {
    NodeID string // node_id
    Epoch string  // epoch，Scheduler 启动 UUID
}
type SourceContext struct {
    Node NodeRef     // node
    RuntimeID string // runtime_id
    ProcessID string // process_id，注册身份，非 Linux PID
}
type EventDTO struct {
    AppName string       // app_name
    Category string      // category
    Type string          // type，语义事件名
    Objs []ObjRef        // objs
    Source SourceContext // source
}
```

- Source 始终指向最初发起业务请求的 Runtime。每次 Put 生成一个对象，对应事件的 objs 长度为 1。由同一事件派生的任务共享引用，各自有唯一 TaskID。
- ObjRef 的三元组在各节点含义相同。移除旧 ID 寻址和 EventDTO.pool_epoch 校验。禁止把节点 Epoch 拼进对象键。Source 替代旧消息格式的单独来源 PID，业务 API 兼容字段由 Runtime 映射。
- 示例引用为 `{"bucket":"smf-demo","object_key":"smf-demo/SessionDataA/550e8400-e29b-41d4-a716-446655440000","type":"SessionDataA"}`。

## 调度器使用的资源、任务和回调记录

```go
type Demand struct { CPUm, MemoryBytes int64 }
type NodeMember struct {
    Node NodeRef
    ActorAddress, AppName, ConfigDigest, ManifestDigest, Status string
    LastSeen time.Time
}
type ResourceReport struct {
    Node NodeRef
    Sequence uint64
    Total, Available Demand
}
type NodeResourceView struct {
    ResourceReport
    Status string
    LastUpdate time.Time
}
type RoutingContext struct {
    Origin, Previous NodeRef
    VisitedNodes []string
    HopCount, MaxHops uint32
}
type RemoteTask struct {
    TaskID, AttemptID, AppName, SoName, FuncName string
    ConfigDigest, ArtifactSHA256 string
    Resource Demand
    Objs []ObjRef
    Source SourceContext
    Route RoutingContext
    DeadlineUnixMS int64
}
type TaskStatus struct {
    TaskID, AttemptID, State, Code string
    Reporter NodeRef
    Revision uint64
}
type Callback struct {
    MessageID, SoName, FuncName, ArtifactSHA256 string
    Event EventDTO
    AttachObjs bool
}
```

Origin 是创建本次 Task 的节点，Source 跨后续事件保持原业务地址。接管请求携带发送前路径，Previous 等于发送者，接收者检查自身不在路径中并追加。HopCount 是已成功转发的次数。绝对截止用 Unix 毫秒，节点需校时。CPU 为毫核，内存为字节。进程样本增加配额组 ID、父组 ID、组容量及用量，节点报告不携带队列空位数。

## 跨节点 Protobuf 消息的字段编号

以下字段按列出顺序从 1 编号，保留已分配编号。string、bool、uint32、uint64、int64 和嵌套消息分别对应上面的 Go 类型，切片为 repeated。嵌入字段按嵌套消息传输。LastSeen、LastUpdate 和本地状态不发送。

| 消息 | 字段顺序 |
|---|---|
| Envelope | version(string，2.0), request_id, sender(NodeRef), target_id, target_epoch, kind, payload(bytes), code, detail。首次握手可空目标身份 |
| MemberHint | node(NodeRef), actor_address |
| MemberHello | member(MemberHint), app_name, config_digest, manifest_digest |
| RegisterAck | self(MemberHello), members(repeated MemberHint) |
| Sync | members(repeated MemberHint) |
| Demand | cpu_m, memory_bytes |
| ResourceReport | node, sequence, total, available |
| RoutingContext | origin, previous, visited_nodes, hop_count, max_hops |
| RemoteTask | task_id, attempt_id, app_name, so_name, func_name, config_digest, artifact_sha256, resource, objs, source, route, deadline_unix_ms |
| HandoffAck | task_id, attempt_id, state, code |
| Resolve / ResolveReply | 请求 task_id, attempt_id。响应 ack(HandoffAck), next(NodeRef，可空), status(TaskStatus，可空) |
| TaskStatus | task_id, attempt_id, state, code, reporter, revision |
| StatusAck | task_id, revision |
| Callback | message_id, so_name, func_name, artifact_sha256, event, attach_objs |
| MessageAck | message_id, code |

task_id、attempt_id、message_id、request_id 各自使用不同 UUID。去重状态按实例维护。TaskStatus 的 ACCEPTED、SUCCEEDED、FAILED 只能向终态推进。同一报告者发来的消息按 revision 忽略旧版本。节点成员按 node_id 索引，资源报告只允许当前 epoch 覆盖。

## 结构关系和本地视图

```mermaid
classDiagram
EventDTO --> ObjRef
EventDTO --> SourceContext
TaskInstance --> FunctionDefinition
TaskInstance --> RemoteTask
RemoteTask --> RoutingContext
RemoteTask --> ObjRef
TaskInstance --> TaskStatus
```

*事件携带对象引用和业务来源，调度时再补充函数定义、转发路径和执行状态。*

```mermaid
classDiagram
NodeMember --> NodeRef
NodeResourceView --> ResourceReport
ResourceReport --> NodeRef
ResourceReport ..> ProcessResourceView : 汇总
ProcessResourceView --> RuntimeIdentity
MessageWire --> Callback
Callback --> EventDTO
SourceContext ..> RuntimeIdentity : 定位
```

*节点身份关联成员与资源快照，进程身份用于把回调精确送到原 Runtime。*

```go
type RuntimeIdentity struct { SchedulerEpoch, RuntimeID, ProcessID string }
type ProcessResourceView struct {
    Identity RuntimeIdentity
    GroupID, ParentGroupID string
    Total, Available Demand
    AvailableSlots int
    Ready bool
    LastUpdate time.Time
}
type TaskInstance struct {
    Task RemoteTask
    Target *RuntimeIdentity
    State string
    Revision uint64
}
type MessageWire struct { AppName string; Callback Callback }
type MemberHint struct { Node NodeRef; ActorAddress string }
type MemberHello struct { Member MemberHint; AppName, ConfigDigest, ManifestDigest string }
type HandoffAck struct { TaskID, AttemptID, State, Code string }
type ResolveReply struct { Ack HandoffAck; Next *NodeRef; Status *TaskStatus }
```

这里给出 V2.0 领域结构。原 TaskInstance.Ref 和 TaskEnvelope 单引用转换改为对 objs 数组检查后逐项复制。没有目标进程时 Target 为 nil。本地任务首次跨节点前分配 AttemptID，节点未转发时无需远程尝试标识。摘要规则见 [配置](configuration.md)。

| 对象 | 创建与维护 | 消费与回收 |
|---|---|---|
| ObjRef / EventDTO | Pool 写成功后创建 | Stager 校验，引用随对象到期 |
| NodeMember / NodeResourceView | 发现模块握手、资源模块定时更新 | 调度只读，代次变更时替换 |
| ProcessResourceView | 进程资源管理模块合并报告和预占记录 | Runtime 注销后失效 |
| TaskInstance / RemoteTask | Stager 创建，调度器维护 | 接管者只改路由和本地目标，结算后按查询窗口回收 |
| MessageWire | actor 类事件生成 | 来源 Runtime 去重并回 ACK |

## 节点资源报告示例

以下是 ResourceReport 的 Protobuf JSON 诊断表示，64 位整数用字符串，实际远端传输为二进制。

```json
{"node":{"nodeId":"node-b","epoch":"1b8bb0ad-f967-41c1-85a3-c1452fe4402b"},"sequence":"41","total":{"cpuM":"4000","memoryBytes":"4294967296"},"available":{"cpuM":"500","memoryBytes":"536870912"}}
```
