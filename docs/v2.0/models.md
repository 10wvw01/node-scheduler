# node-scheduler V2.0 数据结构定义

[详细设计](design.md) · [接口契约](interfaces.md) · [数据结构定义](models.md)

设计基线为 main 的 0086b643。本文描述 V2.0 目标行为，现有 V1.0 程序尚未实现。

## 三仓共享定义

以 node-scheduler/common/model 和 common/ipc 为共享类型发布位置。下列为 V2.0 目标类型。字段按表中顺序对应 snake_case 线名，标识符为非空字符串。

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
- ObjRef 的三元组在各节点含义相同。移除旧 ID 寻址和 EventDTO.pool_epoch 校验。禁止把节点 Epoch 拼进对象键。Source 替代旧线协议的单独来源 PID，业务 API 兼容字段由 Runtime 映射。
- 示例引用为 `{"bucket":"smf-demo","object_key":"smf-demo/SessionDataA/550e8400-e29b-41d4-a716-446655440000","type":"SessionDataA"}`。

## 调度域模型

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

Origin 是创建本次 Task 的节点，Source 跨后续事件保持原业务地址。接管请求携带发送前路径，Previous 等于发送者，接收者检查自身不在路径中并追加。HopCount 为已完成边数。绝对截止用 Unix 毫秒，节点需校时。CPU 为毫核，内存为字节。进程样本增加配额组 ID、父组 ID、组容量及用量，节点报告不带队列位。

## Protobuf 线协议分配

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

task_id、attempt_id、message_id、request_id 各自使用不同 UUID。去重状态按实例维护。TaskStatus 的 ACCEPTED、SUCCEEDED、FAILED 只能向终态推进。同一报告者按 revision 去旧。节点成员按 node_id 索引，资源报告只允许当前 epoch 覆盖。
