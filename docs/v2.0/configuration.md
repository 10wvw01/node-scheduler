# node-scheduler V2.0 · 调度与应用配置

[本仓目录](README.md) · [接口契约](interfaces.md) · [数据结构](models.md)

`app.json` 决定数据写入后触发哪个函数或回调，各节点使用相同内容。`cluster.json` 说明本节点是谁、怎样找到其他节点、何时转发任务，各节点分别配置。

## 配置传递

```mermaid
flowchart TD
A[app.json 唯一原件] --> N[Scheduler]
A --> P[Pool]
C[cluster.json 每节点一份] --> N
N -->|Required| R[Runtime]
R -->|能力清单| N
N -->|配置和插件清单摘要| B[对端兼容性检查]
```

*各节点共享 app.json，分别配置自己的 cluster.json。调度器用摘要核对应用和插件版本。*

## app.json

```json
{
  "app_name": "smf-demo",
  "objects": [
    {
      "type": "SessionDataA",
      "event": {
        "category": "task",
        "type": "data-a-ready"
      }
    },
    {
      "type": "ResultDataB",
      "event": {
        "category": "actor",
        "type": "data-b-ready"
      }
    }
  ],
  "functions": [
    {
      "so_name": "libvoicetask.so",
      "func_name": "TaskA",
      "resource": {
        "cpu_cores": 0.5,
        "memory_mb": 64
      },
      "trigger_events": [
        {
          "category": "task",
          "type": "data-a-ready"
        }
      ]
    }
  ],
  "messages": [
    {
      "so_name": "libvoicetask.so",
      "func_name": "NewResultNotify",
      "attach_objs": true,
      "trigger_events": [
        {
          "category": "actor",
          "type": "data-b-ready"
        }
      ]
    }
  ]
}
```

数据池按 `objects` 查对象对应的事件。调度器用 `functions` 查 task 事件，用 `messages` 查 actor 事件。cpu_cores ×1000 得到毫核，memory_mb ×1048576 得到字节，转换结果须为正整数且不溢出。trigger_events 按类别与类型精确匹配；同一函数同一事件只允许一次。app.json 的字节副本必须完全一致。

## cluster.json 配置示例

```json
{
  "node_id": "node-a",
  "actor": {"provider":"protoactor","listen":"0.0.0.0:8090","advertise_addr":"10.0.0.1:8090"},
  "discovery": {
    "mode":"auto",
    "seed_nodes":["10.0.0.1:8090","10.0.0.2:8090"],
    "peers":[],
    "sync_interval_ms":5000,
    "offline_timeout_ms":10000
  },
  "resource":{"broadcast_interval_ms":1000,"expire_timeout_ms":3000},
  "scheduling":{"cpu_threshold":0.1,"memory_threshold":0.1,"max_hops":0,"remote_dispatch_timeout_ms":500}
}
```

static 的 peers 为带 node_id、actor_address 的对象数组。每节点公布可达且唯一地址，禁止通配地址作为公布地址。阈值取 [0,1)，时间配置为正，广播间隔 < 过期时间 < 离线时间。max_hops 为非负整数。种子模式首节点可只配置自身。

## 摘要与本地绑定

config_digest 为 app.json 原始字节的 SHA-256 小写十六进制。manifest_digest 按 functions 再 messages 的配置顺序生成。每项以 so_name、func_name、builder（0 或 1）、SO 文件 SHA-256 小写十六进制四列组成，制表符分隔，每行含 LF 结尾。拒绝带制表或换行的名称，对拼接后的 UTF-8 字节计算 SHA-256 小写十六进制。Runtime 上报原始清单，Scheduler 按清单重算。

V2.0 本地 TaskEnvelope 增加 source，MessageWire 通过 EventDTO.source 传递。Runtime 在调用插件前以来源绑定 SDK，旧业务 Pid 仅作兼容。回调目的进程必须匹配完整 SourceContext。地址发现不授予调度权限。

## 生效时机及校验

| 项目 | 样机值 | 校验 |
|---|---|---|
| node_id / advertise_addr | 每节点唯一 | 监听地址可为通配，公布地址必须可达 |
| discovery.mode | auto | static 时必须提供明确 peers，忽略种子 |
| sync_interval_ms | 5000 | 正整数，同步地址时不更新资源数据 |
| broadcast / expire / offline | 1000 / 3000 / 10000 ms | 按序递增 |
| cpu_threshold / memory_threshold | 0.1 / 0.1 | 独立浮点比值，严格大于 |
| max_hops | 0 | 配置零表示在任务创建时计算，报文零表示不能再转发 |
| remote_dispatch_timeout_ms | 500 | 仅限制一次等待，不能延长任务截止 |

建议沿用 APP_CONFIG_PATH、IPC_DIR，新增 CLUSTER_CONFIG_PATH。服务启动校验，变更发布时整组重启。远端双向身份认证为部署建议，具体 Proto.Actor 版本和证书接入需在开发阶段验证。
