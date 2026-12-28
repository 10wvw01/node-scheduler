# Node Scheduler V2.1 实施分支

使用 Go 1.24.13。先准备 [三仓部署与验收](https://github.com/10wvw01/business/tree/feature/v2.1-implementation/scripts/v21)。配置入口为 APP_CONFIG_PATH、CLUSTER_CONFIG_PATH、IPC_DIR。每个调度器进程运行一个 ActorSystem。固定的 Proto.Actor Remote 在启动时设置进程级 gRPC 日志器，多个实例应分进程运行。

[九章详细设计](docs/v2.1/01-overview.md) · [Protobuf 定义](internal/actor/pb/cluster.proto)

- 使用本地 SpawnNamed 建立四个命名 Actor。remote.Register 提供远程激活类型，remote.SpawnNamed 请求对端新建实例，本系统直接寻址既有 PID。
- 经批准在 ResolveReply 追加字段 4 next_attempt_id，以便未收到上一跳确认时仍能逐跳核实执行者。缺少链路证据时不确认下游终态。查询、状态重传均使用新请求编号。
- 任务截止默认使用样例的 5 秒会话预算。接管记录在截止后另留 10 分钟。进程内去重状态不跨调度器重启持久化。远程通信部署在可信隔离网络内。
- 从仓库根运行 make test 和 make vet，包含嵌套的 common 模块。生成协议代码使用 protoc 29.3 和 protoc-gen-go v1.36.6，命令为 `protoc --go_out=. --go_opt=paths=source_relative internal/actor/pb/cluster.proto`。
- acceptance 构建标签仅供测试使用，允许测试镜像填满 Runtime 队列和注入接管回复丢失或延迟。常规构建不启用。

# node-scheduler V2.0 设计

[V2.0 文档目录](docs/v2.0/README.md) · [详细设计](docs/v2.0/design.md) · [接口契约](docs/v2.0/interfaces.md) · [数据结构定义](docs/v2.0/models.md)

[data-pool V2.0](https://github.com/10wvw01/data-pool/tree/feature/v2.0/docs/v2.0) · [business V2.0](https://github.com/10wvw01/business/tree/feature/v2.0/docs/v2.0)

本分支当前仅提交设计文档。以下构建和运行说明对应 V1.0。

---

# node-scheduler V1.0

[概要设计](docs/overview.md) · [详细设计](docs/design.md) · [使用说明](docs/usage.md)

从 [Pheromone-mini V1.5.0](https://github.com/10wvw01/Pheromone-mini/tree/e5f662eb99742148158d8026b299b164f43853a9) 拆分。适用于 Linux amd64、Go 1.24.13、CGO 和 gcc。

## 构建与部署

在仓库根目录运行 make build、make vet、make test。测试需要 UDS 和 memfd。common 是嵌套 Go Module，包含 app 解析、共享模型、IPC、资源契约及配置。各模块通过 go.mod 固定版本。完整三仓部署见 [business](https://github.com/10wvw01/business)。

## 组件边界

- cmd/node-scheduler 只读取 config/app.json 的部署副本，不挂载 SO。保留调度、资源账本、任务结算、Owner 保留和释放、消息路由。
- pkg/runtime 随业务进程编译。runtime.Run(ctx, actor) 负责进程注册、资源上报、本地准入、队列、Worker、插件加载和 Actor 回调。业务函数签名见 pkg/taskapi。
- Node 通过 NODE_HELLO 返回所需函数清单。单个 Runtime 逐项验证 SO、导出符号及签名，在 REGISTER_RUNTIME 中按原顺序上报清单及 SHA-256。缺项或同一 SO 摘要冲突会被拒绝。摘要用于版本一致性，部署目录和 IPC 参与方必须可信。
- MESSAGE_DELIVER 只传路由、构造函数元数据、事件和引用。无论 attach_objs 取值如何，Node 都在通知 ACK 前保留对象，Runtime 在去重后调用 MessageBuilder，再按 attach_objs 决定是否把引用传给 Actor。构造失败通过消息 ACK 反馈，事件 ACK 不代表业务已完成。
- 修改配置或插件后需整组重新部署。只在 Runtime 中加载可信插件。Node 与 Pool 共用同一份 app.json。
