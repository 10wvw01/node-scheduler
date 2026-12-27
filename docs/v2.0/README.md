# V2.0 · 系统设计与调度仓目录

本目录为目标设计。当前程序基线为 V1.0，示例参数与验收条件供实现和测试使用。

建议先读总体设计 S01–S06，再按任务触发、资源、调度、结算和回调的顺序走读。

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
