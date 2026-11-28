# 后续候选：容量与背压第一期

日期：2026-11-28。核对基线：`2fc2ae3d8f876d1ee3532ceac40e56499b65451c`。

2026-11-28 用户明确要求优先让已标定的核心能力简单易用、先解决用户核心痛点。
据此，**容量与背压提案后移，不再作为 IT-10 的默认建议**；新的规划方向见
[核心任务易用提案](./IT-10-core-task-usability-proposal.zh.md)。

CH-C5 仍是候选，未领取实现增量，正式优先级与验收以 [ROADMAP](./ROADMAP.zh.md) 为准。
下文保留原拟 IT-10 的估算和验收作为后续讨论资料，不代表当前承诺或已实现功能。
未来决定立项时，再按[迭代规则](./iterations/README.md)生成 `spec.md`、`plan.md`、`tasks.md`。

## 目标与当前事实

目标：在明确的 standalone 负载画像下，让维护者能够判断“队列在哪里等待、当前限制实际是什么、
什么时候应降低负载或切换 metadata backend”，并用慢 sink、故障和重放证明这些判断有依据。

这承接 CH-C5 的容量曲线、可配置限制、可见背压和可复验超限行为。
第一期交付运行事实与既有控制的验证；全实例准入和所有执行模式的统一预算另行分期。
第一期结束不能据此把整个 CH-C5 标为 delivered。

当前依据：

- IT-9 / EV-3 已交付，最终 HEAD 的
  [CI 46036495324](https://github.com/a8851625/openetl-go/actions/runs/46036495324) 为 36/36 jobs success。
  [验收记录](./iterations/IT-9-resource-metrics/evidence/acceptance.md)明确：镜像体积、启动和离线恢复
  不等于持续吞吐、多管道容量或运行时内存准入。
- [pipeline spec](../internal/etl/pipeline/spec.go)已有 `batch_size`、`backpressure_buffer`、
  transform worker、`max_active_shards` 与 `sink_concurrency` 配置及部分校验。
  [线性 Runner](../internal/etl/pipeline/pipeline.go)已有有界记录 channel；
  [metrics](../internal/etl/pipeline/metrics.go)与
  [server](../internal/etl/server/server.go)已有背压深度/容量的观测路径。
  不重复实现这些能力；补充的是有效配置解释、阻塞时间/原因及当前版本的故障证据。
- [容量脚本](../hack/bench_capacity.py)和
  [资源基线](./resource-baseline.md)已有历史容量曲线。
  脚本的观测 executable 不包含 GoFrame UI/proxy，其 RSS 不能直接作为完整生产 app 的 RSS。
  必须核对它与 v3/source inventory 的兼容，并明确两种 profile。
- UI-E 仍缺 3–5 名外部目标参与者；技术迭代不依赖参与者，也不替代该用户研究。
- 运行历史遗留 P2 尚需当前版本复现和单独验收，不并入本轮主任务。

## 容量与顺序

沿用上轮选择：1 位实现者、两周参考窗口、10 个工作日，每天 4 个专注小时。
总容量 40 小时；承诺 32 小时；缓冲 8 小时（20%）。
这是规划假设，不是最近三个 sprint 的实测 velocity，也不等于测试的墙钟耗时。

| 顺序 | 一个可观察结果 | 最小范围与主要验收 | 估算 |
| --- | --- | --- | ---: |
| T10.1 当前容量有可复核依据 | 维护者能取得当前 commit/image/profile 的容量曲线，而不是沿用历史数字 | 核对 v3 输入/源码与 executable 身份；复用容量 harness 的可用部分；主画像输出 1/4/8/16 条管道的吞吐、RSS、队列和 checkpoint age。完整 app 与观测 executable 分别标记 | 8 h |
| T10.2 实际限制可解释 | YAML/API/UI 操作同一配置，操作者能知道实际批量、缓冲和并发边界 | 复用既有字段与校验，补有效配置摘要和缺失的 field issues；旧 spec/default 往返保持；说明 source 预取/transform/source 内部缓冲是否计入，不支持的限制不可被当作已生效 | 6 h |
| T10.3 等待过程可定位 | 操作者能看到读取在等队列腾空多久，及服务端直接观测到的等待原因 | 在真实阻塞点补累计等待时长、当前等待状态/原因；与既有 depth/capacity 一起通过 API、Prometheus 和现有详情页呈现；重启重置、停止清除和 unknown 语义一致 | 10 h |
| T10.4 控制效果与恢复可验收 | sink 变慢或恢复后，队列行为和最终数据结果有可重复证明 | 当前保存的完整 app 执行饱和/慢 sink/outage、停止/重启、ack 后 crash、checkpoint reset 与 DLQ replay；按业务键/版本核对，记录内存/队列曲线；收口 runbook 与当前 CI | 8 h |
| 缓冲 | 处理上述验收中的实际失败、CI 重跑和交接 | 不用于新增 connector、额外执行模式或第二主任务 | 8 h |

所有任务由同一实现者依次推进：T10.1 → T10.2 → T10.3 → T10.4。
建议第 1–2 天完成 T10.1，第 3–4 天推进 T10.2/T10.3，第 5–6 天收口 T10.3，
第 7–8 天完成 T10.4，第 9–10 天为缓冲。正式执行最多四个承诺 round，
第五 round 只用于本项必需验收或交接；不自动领取第六个增量。

若 T10.1 的当前容量/画像输入不能成立，后续任务不以历史值或空报告继续宣称有依据。
超出 32 小时的相邻需求写入有界后续，不把验收数字不断改小。

## 验收范围与数据语义

主画像建议冻结为 native Linux、standalone/default、2 CPU、1 GiB、`GOMAXPROCS=2`、
UID 1001、API TLS/auth/audit、SQLite metadata；主数据路径为
`mysql_cdc -> mysql upsert`。不要求 Redis，不增加 ClickHouse native/HTTP/async 吞吐专项。
MySQL/PostgreSQL metadata 维持原有回归门禁；本期 SQLite 曲线不认证其他 backend 的容量。

建议的可复验输入和判定：

1. 每个 1/4/8/16 管道档位至少 3 次独立测定，预热至少 60 秒、稳定观测至少 5 分钟。
   固定并记录 offered rate、记录大小、批量/缓冲、依赖资源和依赖版本；
   档位超载必须如实报告，不能只保留成功档位。吞吐、lag/checkpoint age 与 RSS 分别记录。
   不先承诺“支持 N 条管道”；未出现拐点时结论只能是测定范围内的结果。
2. 可复现的慢 sink/队列饱和必须触发有界等待，队列深度不超过有效 channel 容量；
   等待状态/时长来自实际阻塞点。单条大记录和 source 预取另列测试，
   记录数限制不能被描述成硬内存限制。内存/队列阈值按声明 profile 比较，不能靠 OOM 控制负载。
3. 当前字段、default、兼容 spec、validate/preflight、API 摘要和 UI 往返一致。
   `source_concurrency` 等 reserved/not-active 配置必须维持明确警告，不能仅因可解析就宣称生效。
   本期不修改 logical shard ownership 或 checkpoint identity。
4. 每条管道使用独立目标表，记录含业务主键 `id`、源 revision 和固定 payload。
   正常、故障和重放完成后核对源/目标最终主键、revision/value 与应处理记录。
   at-least-once 允许重复投递，由已有 upsert 路径吸收；不以物理写入次数等于一次作为验收。
5. Sink acknowledgement 或失败记录的 durable DLQ 是既有 checkpoint 安全边界。
   排队等待本身不丢记录、不写伪失败 DLQ、不提前推进 checkpoint。
   DLQ 保存失败时继续阻断；取消/停止后未提交的源位置由重启/replay 再处理。
6. 遥测只保留状态、计数、耗时与受控 ID，不包含 secret、TLS 私钥或业务 payload。
   UI 不按“队列高 + sink latency 高”推断权威根因；unknown 和独立信号如实展示。

容量/RSS 时间曲线先做有依据的观测，不直接复制 IT-9 的体积阈值。
有界队列、checkpoint/DLQ 安全、不丢数据、输入/测量有效性和秘密检查从第一期开始就是硬验收。
性能 warning 转为发布 blocking 需要后续稳定观测与明确 policy 决策。

## 允许修改的组件与证据

实现时从现有路径扩展，正式三件套再冻结确切文件：

- 容量 harness 与最近 tests：`hack/bench_capacity.py`、`hack/test_bench_capacity.py`，
  必要的受控慢 sink/e2e fixture；不重写 IT-9 归档算法或调整 size policy。
- 既有 spec/Runner/metrics/parallel 摘要，以及 server validate/preflight、metrics/API 的最近 tests。
  不新建另一套 scheduler、运行时执行模型、StateStore 或 metadata schema。
- `web/src/lib/types.ts`、`web/src/lib/api.ts` 与现有 pipeline 详情/向导中必要的配置和诊断呈现，
  使用真实服务端字段。没有新的 UI 信息架构或大规模 redesign。
- 本迭代 evidence、`docs/resource-baseline.md` 与运维 runbook。
  修改资源文档前须保留现有用户 diff；认证证据在最终运行时修改之后刷新。

最终证据至少包含输入/profile、源码和镜像/可执行文件摘要、逐档原始样本、
慢 sink/取消/故障/replay 日志、主键/版本对账、UI/container checks 与验收矩阵。
观测 executable 的数据和完整 app 的数据分别存放，不能互相代替。
先跑相关单测与 `-race`，再跑对应真实容器/e2e，最后验证同一最终 HEAD 的
source、三 storage/frontend、exact-candidate 和 Delivery Passed；不新增 allowlist。

## 风险、解除条件与回滚

| 风险或依赖 | 处理 |
| --- | --- |
| 共享机器、依赖 CPU 或 source offered rate 成为瓶颈 | 分别记录 app/producer/dependency 画像；结果只适用于该画像，不给通用性能承诺 |
| 历史容量 harness 与 v3 身份/安全规则存在兼容差异 | T10.1 先核对并作最小适配；缺真实输入时不计 pass，不放宽 archive/source 校验 |
| 原生容器、MySQL 镜像或隔离空间缺失 | 记录为具体外部 blocker；owner 为执行环境维护者，输入为 native runtime + 固定依赖镜像 + 自有网络/卷，unblock 是一管道实际读取/写入/对账 smoke |
| UI 数据来自非当前进程、unknown 或零容量 | 明确 known/unknown 与累计值重置边界；不显示误导性的 0% 或自动恢复建议 |
| 并发测量与 lifecycle state 竞争 | 在饱和、Stop、restart 和 metrics 并发读取中跑 race/真实取消验证；不忽略持久化错误 |
| 估算偏小 | 缓冲只补必需证据；明确记录 active/外部 blocker，不将第一期或整个 CH-C5 提前关闭 |

回滚以停用新增诊断/观测、恢复既有有效配置行为为边界。
不删除 checkpoint/DLQ 或改变源位置，不回滚外部已写入的业务数据。
预算/诊断字段若需要新增，必须先定义旧版解析兼容，不能把“删字段”当作普遍安全回滚。

## 后续排序建议

CH-C5 第一期验证后，再决定全实例并发准入、记录/字节预算与 parallel/DAG 的统一范围；
这些继续属于 CH-C5 的后续，不能把候选的完整验收缩减成只看队列指标。
其后依次评估 CH-C6 诊断事件、CH-C7 drain/安全 rollout、CH-C8 插件确定性与资源约束。
运行历史 P2 优先补复现，再按伤害单独排序；不借本提案批量修复历史行。
外部参与者到位时按原 UI-E 研究协议另行决定研究和 UI 任务，不用技术通过替代研究结果。

本期不纳入新 connector、通用 SQL planner、复杂窗口、distributed 扩展、跨 sink exactly-once、
MaxCompute 认证、插件市场、竞品横向跑分或公开发布。先把已有路径的运行边界做实。
