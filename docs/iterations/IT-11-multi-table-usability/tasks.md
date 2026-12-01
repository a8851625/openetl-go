# IT-11 领取任务

用户授权：完成下个迭代的任务领取、开发、测试验证。2026-11-30：T11.1–T11.4 delivered；Round: 4/5 closed，未领取第五轮或新范围。

| Round | 增量 | 状态 | 依赖 | 小时 | 证据 |
| --- | --- | --- | --- | ---: | --- |
| 1/5 | T11.1 真实选表到写入（A1/A4） | delivered | IT-10 delivered、native 服务与完整 app | 6 | evidence/t11.1.md |
| 2/5 | T11.2 后端逐表预检（A2/A3） | delivered | T11.1 delivered | 8 | evidence/t11.2.md |
| 3/5 | T11.3 逐表核验（A5/A6） | delivered | T11.2 delivered | 8 | evidence/t11.3.md |
| 4/5 | T11.4 恢复与最终认证（A7–A10） | delivered | T11.3 delivered | 10 | evidence/t11.4.md、acceptance.md；CI46300079932 38/38、25 mandatory cases |
| 5/5 | 必需补验收/安全交接 | deferred | A1–A10已通过，缓冲未使用；不领取新范围 | 8 buffer | evidence/acceptance.md |

## 每轮验收与非目标

T11.1：真实 UI 三表勾选/PK、旧单表与高级字段/refs/draft 保留；普通 spec 经真实 API 跑三表首批/CRUD，未选表不加入。
非目标逐表完整 preflight 和结果/恢复界面（归后续增量），不改源序算法。失败时不生成假主键/强制跳过 snapshot。

T11.2：实际 source/target/PK/DDL 与逐表问题；目标碰撞/缺 PK/权限/旧 schema 负向，warning/unknown 契约保留。
非目标 schema compiler、自动修复源权限或扩大所有连接器认证；preflight 失败不落库，未知 target 不宣称通过。

T11.3：三表当前态内容/行数分别正确；不同内容同计数负向；unsupported 真实；同 UUID 直达/刷新/返回。
非目标 Transform 对账、全局导航、核验历史表；只读两端，回滚不得恢复不可比较摘要的成功结论。

T11.4：混合 identity 路由、dry-run 零写入、replay/backlog 真实、停止影响与选表 resync、恢复/重放/crash 无丢失；完整保存候选/门禁。
非目标 incident 平台、自动 replay、清表、零停机、独立 checkpoint、发布/merge；保留 checkpoint/DLQ/key。

## Claim / close 模板

```text
Round: n/5
Roadmap item: IT-11 / T11.n
Profile/path: standalone/default, SQLite, mysql_snapshot_cdc -> ClickHouse HTTP/24.3
Objective: one observable outcome from the table
Scope: plan.md's increment-specific files
Non-goals: increment-specific exclusions
Acceptance: spec A1–A10 subset plus current increment checks
Evidence: exact commands/raw output/probe hashes/evidence note
Result: active|delivered|blocked_external
Residual/follow-up: next eligible increment or precise blocker
```

环境 blocker：native runtime/固定镜像/浏览器工具由环境维护者提供；解除命令为本轮完整 app 三表首批/核验 smoke。
内部代码/类型/生命周期错误不是外部 blocker。每轮补 tests/docs/acceptance，未满足 scope 不得 delivered。
