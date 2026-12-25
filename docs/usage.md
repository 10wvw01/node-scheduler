# node-scheduler V1.0 · 使用说明

[仓库首页](../README.md) · [概要设计](overview.md) · [详细设计](design.md) · [使用说明](usage.md)

## 1. 独立编译与测试

在本仓根目录执行。要求 Linux amd64、Go 1.24.13、gcc、make、CGO，测试环境需要允许 UDS 和 memfd。首次编译需要能下载 go.mod 锁定的模块。

```bash
export GOWORK=off CGO_ENABLED=1
go version
go mod verify
make build
make vet
make test
```

程序生成在 `build/node-scheduler`。make test 包含根模块与 common 的普通及竞态测试。可按问题缩小范围。

```bash
go test ./tests/app ./internal/node ./tests/node -run 'Test(Config|Capabilities|NodeWithoutSO)$'
go test ./tests/scheduler -run 'Test(TieAndExit|UnknownAndReconciliation)$'
go test ./tests/runtime -run 'Test(Actor|AttachAfterBuild)$'
```

## 2. 修改调度规则

以 [完整样例](../config/app.json) 为起点。增加计算函数时先确定数据对象和生成事件，再登记导出函数。下列片段是 functions 数组中的一项。

```json
{
  "so_name": "libvoicetask.so",
  "func_name": "TaskA",
  "resource": {"cpu_cores": 0.5, "memory_mb": 64},
  "trigger_events": [{"category": "task", "type": "data-a-ready"}]
}
```

- objects 的 type 使用 Go 具名结构体名称。task 对应 functions，actor 对应 messages。
- SO 填文件名。函数和构造器的导出名称在应用内不能重复。messages 必须显式填写 attach_objs。
- 修改后核对事件生产者和消费者能否配对。仅通过 JSON 校验不能证明业务 SO 存在，必须再验证 Runtime 注册。
- 集成仓默认按 go.mod 获取本仓。联调本地修改时按 [联合开发说明](https://github.com/10wvw01/business/blob/main/docs/usage.md) 启用工作区并重新构建。

## 3. 前台调试

先按 [数据池使用说明](https://github.com/10wvw01/data-pool/blob/main/docs/usage.md) 启动 Pool。两个终端使用同一用户、同一 IPC_DIR 和同一份配置。以下命令在 node-scheduler 根目录执行。

```bash
export IPC_DIR="${XDG_RUNTIME_DIR:-/tmp}/pheromone-$UID"
export APP_CONFIG_PATH="$PWD/config/app.json"
./build/node-scheduler
```

启动后先检查 `subscribed pool_epoch=`。业务进程注册后应出现 `runtime=` 和 endpoint。没有业务进程时可验证订阅，无法完成任务闭环。完整实验用 business 的 make smoke 或 make deploy，勿与手动进程共用 Socket。

| 环境变量 | 默认值 | 作用 |
|---|---|---|
| MAX_INFLIGHT_DISPATCH | 4 | 限制并发下发 |
| DISPATCH_TIMEOUT | 100ms | 等待下发响应 |
| TASK_ACCEPT_DEADLINE | 500ms | Runtime 接收窗口 |
| TASK_STAGING_CAPACITY / MESSAGE_STAGING_CAPACITY | 各 128 | Node 暂存容量 |
| WORKERS / TASK_QUEUE_CAPACITY | 2 / 32 | 在业务进程设置 |
| MESSAGE_DISPATCH_TIMEOUT / MESSAGE_RETRY_LIMIT | 1s / 3 | 单次消息等待时间及额外尝试上限 |

## 4. 排障

| 现象 | 先查什么 |
|---|---|
| APP_CONFIG_MISMATCH | 比较 Pool 和 Node 的 config_sha256，使用同一文件重新部署 |
| INVALID_PLUGIN / CAPABILITY_MISMATCH | 到 source 检查 SO、导出签名和构建版本，核对清单顺序 |
| NO_RESOURCE | 查 terminal 的 decision，依次核对 READY、配额、使用量和队列 |
| DISPATCH_UNKNOWN | 用 TaskID 关联 dispatch、resolve、terminal，避免手工重复提交 |
| PROCESS_OFFLINE | 按来源 ProcessID 核对注册记录，重启后旧路由可能已失效 |

停止前台进程使用 Ctrl+C。下一次启动要重新订阅并等待业务进程注册。
