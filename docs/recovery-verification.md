# 故障恢复与结果核对（#17 有界切片）

从详情 Runs 的精确运行链接打开已关联恢复记录，再进入连接修复、DLQ 和 Integrity。
分享和刷新保留 pipeline UUID、run/recovery/row/operation 身份。服务端只按成功持久化
捕获后记录的 diagnostic 身份建立关系；相同错误、时间或重复 record hash 不建立关系。
旧数据、诊断留存过期/丢失、分页未读、跨对象或精确操作不可定位时明确未知。

历史关联检查最近 20 次运行、最早 1000 个已保留诊断和最近 500 个恢复记录。
恢复详情检查最多 500 个当前 DLQ 行及最近 500 次操作，最多展示 500 行结果，
不足的记录数和追踪缺口单独表达。`replaying`/`in_flight` 只是操作开始事实，重启后
不能证明仍有进程执行。dry-run 只核对已冻结身份，不能证明 sink 可用、写入或业务恢复。

修复实际连接、权限、schema 或服务后重新预检，先 dry-run，再由用户显式 replay。
replay 仍按精确 ID 删除成功行、保留失败/未执行行，并保持源 checkpoint 不变。
ACK 持久化后的重试只完成清理；ACK 持久化前存在重复边界。append 可产生物理重复；
普通 upsert 不保证乱序旧版本保护，需要既有业务键/源版本契约。

恢复详情按真实行 ID 和 record hash 表达已重放、失败、仍在 DLQ、已 ACK 待清理、
操作已开始但活性未知、丢弃与未知。已重放不是业务核验：在 Integrity 核对源目标
业务键、源版本列与内容，查看表/列范围、实际读法、比较方法、时间及限制。计数相同、
resolved 或健康状态不能替代内容比较；持续写入的独立查询也不是一致事务快照。
空表必须有实际查询，未建目标必须显示 missing_target_table，不能把未知行数补零。
已删除死信的操作只保留行 ID 与 record hash，不保留原业务值；无法从该视图还原原
业务键/版本时明确无法确认，需使用已保留源记录/授权证据与实际目标和核验范围对照。

核验摘要保留原查询范围/时间；一分钟后、重启后、运行/配置/连接/写入变化或恢复操作
变化后需重新核验，查询期间变化同样标历史。恢复操作即使没有改变 backlog 数量也会
使旧摘要失效。读取失败显示未知。核验恢复事实的有界检查超限时同样无法确认当前性
（最多 500 个恢复记录、每记录 500 次操作、总计 5000 次操作）。持久化摘要继续排除
业务样本、行 diff、digest、SQL 错误与凭据；本切片没有存储迁移。

## 真实应用复现

在可用容器主机执行以下命令；脚本只使用独立网络、容器与合成业务数据，退出时清理。
Playwright CLI 固定为 `@playwright/cli@0.1.22`，可通过已有安装使用。

```sh
git rev-parse HEAD
docker build -t openetl-go:recovery-verification .
python3 hack/recovery_verification_ui_e2e.py --cli docker \
  --image openetl-go:recovery-verification --out /tmp/openetl-recovery-verification
python3 hack/recovery_ui_e2e.py --cli docker \
  --image openetl-go:recovery-verification --out /tmp/openetl-recovery-regression
```

第一个脚本创建独立 MySQL 源/目标和三条带业务键及版本的记录；用 MySQL 命名锁
等待 source 读取，真实停止 sink 后释放锁。核对 durable DLQ、精确历史关联和失败 replay。
源/目标就绪与后续 SQL（包括命名锁、修复后的查询及直接对账）使用有连接超时的
认证 TCP 连接；MySQL 镜像初始化期间的临时 socket 服务不算就绪。就绪超时、
SQL 或认证失败继续使场景失败，不重试建表/写入，也不生成恢复成功证据。
`python3 hack/test_recovery_verification_fixture.py` 在无容器时回归这一启动竞态及失败传播；
它模拟 fixture 生命周期，不替代真实 MySQL、应用重启或浏览器场景。现有 Recovery
verification job 增量执行该回归，继续执行完整 API/UI 场景与 ACK 回归。
源表与目标表名称不同，使用显式 `table_mapping.rules` 将 `recovery_verify_source` 映射到
`recovery_verify_target`；MySQL sink 优先使用记录表身份，单独设置 `sink.config.table` 不会
覆盖已有表身份。运行、replay 与核验必须指向同一目标。
该 fixture 保持 `auto_create=false`，预建目标表同时定义 `_source_database` 和
`_source_table`：table mapping 将原始源身份保留到 record.Data，MySQL sink 会连同
业务列写入。重启后逐业务键直接 SQL 核对这两个字段，并保存 `target_provenance`；
Integrity 继续对共同业务列 `id/version/value` 做内容比较，额外目标列不替代业务核验。
恢复 sink 并重新预检；浏览器 dry-run 后显式重放选定行，确认其他行与 checkpoint 保留。
浏览器先核对 replay 请求的行/恢复/连接身份、HTTP 200 和已重放数，再核对界面结果、
选定范围剩余数和行移除提示，保存选定 replay 截图；HTTP 失败直接报告实际响应。
应用重启后完成剩余 replay，直接 SQL 按业务键、版本、内容对账，并检查 Integrity 的
full_table_digest 和实际列范围。分享/刷新同一 operation，核对摘要过期、空表与未建目标。
分享/刷新断言的 CSS 属性值引用完整 operation UUID，使数字开头的合法 UUID 同样可定位；
两次定位仍要求同一精确身份。
第二个脚本保留 ACK/结果持久化失败、重启收尾不重写、未知关联、跨范围删除等回归。

产物 `result.json`、`recovery-verification.json`、截图及日志记录实际结果、源码 SHA、
镜像身份、执行文件 SHA256、pipeline/run/recovery/row/operation 身份、checkpoint 前后、
合成源目标数据与 API 核验结果。以真实命令结果为证据，不能仅凭期望镜像 tag 认证版本。
执行文件 SHA256 直接采集 Dockerfile 实际打包和运行的 `/app/main`；采集失败时脚本失败，
不生成最终 proof，不能把此前完成的恢复检查当作整个场景通过。
这些工程复现不证明用户耗时目标。

三 SQL metadata 的 `TestRecoveryVerificationBackends` 验证持久化捕获、重复身份、
部分失败、ACK 结果失败、精确删除、checkpoint、摘要失效和 metadata 重开后的关联；
缺 DSN 的 SKIP 不表示通过。现有 Source retention and replay CI 增量执行这些测试并
拒绝 SKIP，新 Recovery verification job 执行上述真实应用场景，加入原聚合门禁。
本地容器未执行或不可用时必须记录实际失败，精确 PR head 的 Test 全部 jobs 认证由
verify 取得；本实现没有发布、合并或完整 roadmap delivered 声明。
