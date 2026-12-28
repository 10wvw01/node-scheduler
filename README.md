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
