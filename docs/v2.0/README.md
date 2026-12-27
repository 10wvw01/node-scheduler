# V2.0 · 系统设计与调度仓目录

本目录为目标设计。当前程序基线为 V1.0，示例参数与验收条件供实现和测试使用。

从业务进程写入 `SessionDataA` 开始，按下列问题阅读。部署关系和六个完整场景见[系统总体设计](architecture.md)。

| 想了解什么 | 从哪里看 |
|---|---|
| 数据池和调度器各自查什么配置，`stage.go` 何时创建任务 | [任务触发 4.1–4.8](03-trigger.md) |
| 为什么要等 ACK 写操作返回，谁请求下一个节点接手 | [Actor 通信 2.4–2.5](01-actor.md) |
| 进程还能接多少任务，共用 CPU 上限时怎样算 | [资源管理 5.5–5.10](04-resource.md) |
| 本机没有进程可选时，何时转发、何时失败 | [调度管理 6.1–6.3](05-scheduler.md) |
| 接管确认比执行结果晚到，是否要重发 | [任务生命周期 7.3](06-task-lifecycle.md) |

## 本仓文档

- [系统总体设计](architecture.md)
- [调度进程与并发模型](design.md)
- [Actor 通信框架](01-actor.md)
- [节点注册与发现](02-discovery.md)
- [任务触发管理](03-trigger.md)
- [节点资源管理](04-resource.md)
- [调度管理](05-scheduler.md)
- [任务生命周期](06-task-lifecycle.md)
- [消息路由与业务回调](07-message.md)
- [Runtime SDK](08-runtime.md)
- [接口契约](interfaces.md)
- [数据结构定义](models.md)
- [调度与应用配置](configuration.md)

## 三仓联读

[系统总体设计](https://github.com/10wvw01/node-scheduler/blob/feature/v2.0/docs/v2.0/architecture.md) · [统一数据池](https://github.com/10wvw01/data-pool/blob/feature/v2.0/docs/v2.0/README.md) · [业务与联合验收](https://github.com/10wvw01/business/blob/feature/v2.0/docs/v2.0/README.md)
