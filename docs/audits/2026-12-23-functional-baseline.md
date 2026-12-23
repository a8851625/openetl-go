# 功能性与易用性基线审计（issue-1798037366576345621）

日期：2026-12-23。Round: 1/5。只读审计；未改行为、存储、CI、路线图或 maturity，未开展外部用户走查。

## 版本与证据边界

本轮运行源码为 `dbbdf73c5a96e977f97b63b840d00da3e77b5fae`，工作分支 `feature/requirement-13-20261223-1503`。前端 package 标识仍是 `0.2.12-beta.27`；不能据该字符串证明发布身份。没有运行已认证镜像或下载认证归档，本轮源码/构建均**未认证**。后续文档提交不改变产品源码，但也不继承证书。

历史证据：[beta.28 记录](../beta28-certification.md)列出 #24 head `38f94bec09b3d2a4bc1403de541036562a0073ce` 的 Test [51088352519](https://github.com/a8851625/openetl-go/actions/runs/51088352519) 41/41 success，明确 merge SHA 不继承认证。本轮未访问 GitHub，以上只是仓库保存的历史事实，当前状态未独立读回。FR-C1 [最终矩阵](../iterations/FR-C1-first-run-recovery/evidence/c2-acceptance.md)绑定 `37b3254d5ea86ab83355836af0cb1cb7caf32023`，单表119/119、多表136/136及同镜像证据；它是历史本地工程验收，不能当本轮结果。

本轮命令/退出码/脱敏输出见同目录 [execution.md](./2026-12-23-execution.md)。本轮可运行层与实际产品 UI 层分别记录。知识库搜索 `OpenETL 功能 审计 submission first_run 运行历史` 返回无匹配，未采用知识库结论。未运行平台 preflight 或凭据自检。

## 逐项核对与复现入口

下列测试均使用合成数据。源码位置是静态事实，不等于运行成功；实际执行结果以 execution.md 为准。本轮 A1–A7 所列 server 测试均实际 PASS（SQLite/HTTP测试服务器或进程内fixture），storage 的 SQLite conformance 通过；MySQL/PostgreSQL外部测试因无DSN跳过，不算通过。除明确标记前端函数测试者外，本轮浏览器刷新、进程强杀和源目标数据对账均未验证。

| ID / 分类 | 复现步骤、数据范围与预期 | 已找到的事实 / 本轮限制 |
| --- | --- | --- |
| A1 已交付并可回归 | `go test -count=1 -run Submission -v ./internal/etl/server`；同 UUID/spec 并发8次；核对同ID、1个version和receipt；换spec预期409，换key同名可创建；save/read注入故障不得报成功；重建Server后lookup同ID | `submission_test.go`含上述断言及删除后410；`submission.go`receipt有效期7天。`web/tests/submission-flow.test.cjs`模拟create/start响应丢失、仅重试start、未知/过期阻断、只保存key/start；本轮40项前端测试通过。这不是浏览器双击/刷新或真实网络丢包证据。过期七天的真实时间路径本轮未复现。 |
| A2 已交付并可回归 | `go test -count=1 -run FirstRun -v ./internal/etl/server`；0行目标已建/未建/不可确认，read100/ack0在途，read100/ack100待核验，单行API运行后reset | `first_run.go`读取当前generation，read不是ACK，ACK不是内容一致；DLQ/failed→needs_attention，truncated→unknown；`first_run_test.go`含六个表阶段及单行ACK/reset断言。三表100/50/20不同推进速度、空源target探测和真实DLQ组合本轮未验证；历史FR-C1不得替代本轮。 |
| A3 已交付并可回归 | `go test -count=1 -run Verification -v ./internal/etl/server`；保存摘要，再写入、修改spec/connection、超过一分钟、读存储故障、重建Server；核对身份/范围/方法/时间和historical/unknown | `verification.go`新鲜窗口一分钟、每进程HMAC；重启保存摘要可查但旧身份不会recent；safe投影去除row/digest/endpoint。测试覆盖写入/过期/配置/连接变化、unsupported保真、save/read503。前端integrity tests通过：count-only、部分/重复/空表范围不能认证全表内容；真实三表CRUD与两端对账未验证。recent是时效，不等于match。 |
| A4 已交付并可回归 | `go test -count=1 -run Recovery -v ./internal/etl/server`；两条不同node/connection DLQ，按明确event identity筛选；注入replay结果/ACK元数据写失败再开SQLite；保留ACK和同一对象 | `recovery_test.go`包含真实HTTP测试服务器、非法/冲突filter拒绝、错scope不删其他行及持久化ACK边界。前端recovery-routing/dlq-replay-result测试通过；`recovery.ts`比较显式pipeline/event/node/connection身份。Issue→remediation→dry-run→确认replay→业务键/版本对账的浏览器闭环本轮未验证。replay成功不等于内容一致；at-least-once及重复吸收仍须业务key/version/upsert。 |
| A5 已交付并可回归 | `go test -count=1 -run ConnectionReference -v ./internal/etl/server ./internal/etl/storage`；保存未注册runtime的DAG引用，GET references，DELETE预期409；解除引用后删除；加密spec无key时known=false且禁止删除 | server `connection_reference_api_test.go`使用HTTP与持久化spec；storage `connection_references_test.go`包含重启无key不可确认；`ConnectionsPage.tsx`显示引用pipeline/unreadable并阻断未知引用删除。实际浏览器删除确认本轮未验证；不从错误文本猜引用。 |
| A6 已交付并可回归 | `go test -count=1 -run 'MetricsAndHealth|Health' -v ./internal/etl/server`及`npm test`；同ID/generation/采集时间比较Dashboard、列表、详情、API、metrics，注入缺失/旧代际metrics、DLQ未知、breaker和阈值 | 三页面使用`pipeline-health.ts`的derivePipelineHealth；Dashboard/列表通过findMetric关联；前端健康测试通过，覆盖旧generation、重复名称、缺metrics、阈值快照、draining。实际三页面/API/metrics同一采样窗口未验证，异步请求差异不能直接判为缺陷。健康不是累计records或内容核验。 |
| A7 已交付并可回归 | `go test -count=1 -run RunHistory -v ./internal/etl/server`；启动失败→修复→成功，检查两ID旧错误保留；重建Server读取/history；开始/结束写失败、shutdown屏障 | [run-history.md](../run-history.md)及P5-RH1 [R1](../iterations/IT-12-runtime-operations/evidence/r1.md)说明已交付错误持久化；当前`run_history_test.go`有分离/重建Server/API/重试断言。Outcome旧“运行历史P2”不能证明该缺陷仍存在。详情Runs是当前实时统计；history最近20次。真实应用重启及三SQL后端本轮未验证。 |
| G1 可工程修复的功能性缺口（已知契约限制，非本轮新回归） | history结束保存失败后强杀、重新打开metadata：旧running行的结束仍未知；验收须保留旧行、明确unknown，不伪造错误或成功 | `run_history.go`及run-history.md明确pending仅内存；文档已承认强杀可丢尚未持久化的结束事实。正常shutdown重试不等于crash-atomic历史。本轮未做强杀实测，不能声称复现新的产品bug；若后续要求durable pending，将触及存储契约，须另行有界批准。 |
| R1 依赖外部研究判断 | 3–5位目标画像参与者做首次任务、故障修复、小屏值守、文案/指标理解；按匿名协议保存观察 | UI-E spec明确blocked_external；自动化不能证明≤30分钟/≤10分钟、满意度或理解改善。本轮未招募或观察用户，人数/时长无数据。研究前不做全局视觉或导航重构。 |
| B1 已知blocker | `bash hack/e2e-health-ui.sh`在实际容器构建入口运行 | 本轮exit125：Podman socket `/private/tmp/loopforge-openetl/podman.sock` connect refused。未管理VM或绕过平台环境；缺平台提供的可用容器服务。不是产品health失败，其他容器用例未运行。 |
| B2 已知blocker / 排除范围 | 远程/分布式drain、MaxCompute | ROADMAP保留远程/分布式drain未认证与MaxCompute deferred；本轮无该环境/测试，不能用standalone结论推广。UI-E外部输入由产品/研究协调人提供，drain/MaxCompute另循既有批准范围。 |

## 下一批有界建议（不自动领取、不改优先级）

1. **认证产物上的审计复跑**：平台提供可用容器服务和与精确source绑定的保存候选；verify独立读取PR head、Test完整jobs及candidate identity。最小范围仅A1–A7；单表100、三表100/50/20、未选表和0行，MySQL snapshot+CDC→ClickHouse HTTP24.3；SQLite/MySQL/PostgreSQL按实际覆盖分列。依次记录延迟/双击、丢create/start响应、刷新/重启、慢sink/停sink、修复/dry-run/确认replay/对账。每步保存pipeline ID/generation、receipt、scope/method/time、API码及脱敏UI；差异/unsupported/read error必须不绿色认证。验收结果是可独立重放的逐步证据，而非用户体验时长结论。现有Test精确head全jobs及Gate/Candidate/Delivery completed+success才算权威验证。
2. **运行历史残留定位**：先在隔离SQLite夹具复现失败→成功→应用重启，核对旧错误与ID保持；再对最近20条边界、retention及结束保存故障强杀记录实际行为。区分Schedule历史与Detail实时Runs，观察是否存在无法找到历史的具体入口，避免重复实施P5-RH1。若只证实入口口径问题，最小候选是现有/history入口说明与链接，浏览器刷新/重名ID/不可用/旧行回归；若要durable pending，先提出独立存储设计和批准，禁止本审计迁移。未知结束不能冒充成功。
3. **健康采样一致性复跑**：固定同pipeline/generation，记录三页面请求时间、API与metrics采样时间；旧代际、DLQ不可读、breakers、draining各一例。只将同代际且时间窗可比的口径差异列工程缺口；验收为原健康模型和阈值快照一致、旧指标不误报健康，不建立UI-only状态模型。回归含40项前端测试、server health与现有p1-health候选用例。
4. **外部研究保持独立**：产品/研究协调人按UI-E research-protocol安排3–5名参与者；保留匿名原始任务数据与反例后才能讨论信息分层和目标时长。工程审计不能解除此blocker。

全部建议仅操作审计专用可重置资源；用合成business key/version和fixture值，日志只保留身份/范围/时间/计数/状态，不提交业务row diff、完整敏感spec、密钥、URL token或参与者PII。禁止在生产注入故障、删连接或replay；共享持续变化的数据必须标观察时间窗，不承诺两端事务快照。现有`_candidate.yml`已运行p1-health/p1-references/p1-recovery/first-sync/multi-table，release_candidate.py要求run_history用例；本任务不改CI门禁。权威CI由下游verify执行，本轮尚无PR/head run。
