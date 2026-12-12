# FR-C1 技术方案

## FR-C1.1 提交回执

延续 POST /api/v2/pipelines，在 body 增加可选 submission_key（UUID v4）。
新 POST /api/v2/submissions/lookup 以 body key 查询，避免 URL/audit 泄露 key；沿用 API token 鉴权。
key 在该 metadata 实例内唯一；有效期 7 天，过期/原任务已删除返回 410，保留 tombstone，不自动重建。
同 key 的规范化原始 JSON 比对在 connection resolve 之前；服务器内部保存 key/spec 的 SHA256，
不公开 fingerprint，不在回执中存 spec/DSN/业务值。启用现有配置加密时，新请求摘要也用同一
SpecCipher 加密，服务器内部解密后比对；缺旧 key 的比对返回未知，不重建。
lookup 只读身份/时间，不依赖摘要解密。请求的对象键顺序不影响比对，数组顺序保留。
pipeline/current/version/receipt 通过现有 reference guard 同一事务写入，save/receipt failure 全部 rollback。
进程内有界分桶锁防止重复 runtime 注册；跨进程由 SQL 事务/唯一 key 保证单 ID。
旧无 key 客户端保持行为；不支持原子回执的自定义 store 对有 key 请求显式拒绝，不能降级假成功。

向导在发送请求前同步保存 key，localStorage 失败则停止提交；不保存明文 spec 或凭据。
每次恢复先 lookup；找回 ID 后只查询/启动该 ID。请求未知保持 key，不无提示替换。
创建失败且 lookup 确认未保存，可修配置后以同 key 重试；已保存后不将修改草稿发作新 create。
使用 ref 互斥覆盖 validate/create/start；阶段 busy 不被内部 validate 清空。
start 响应未知先读 detail；已经运行不再 start。明确的新提交才清除旧 key。

## 后续增量

FR-C1.2 从当前 runner generation、sink ack 和 checkpoint/DLQ/核验事实推导里程碑。
不使用累计 written 或 producer snapshot phase 推定全量成功；无法确定时说明未知/待核验。
FR-C1.3 在现有 reconcile 保存有界不含业务值的摘要和 revision 信息，读取时重新判定新鲜度。
FR-C1.4 用现有完整 app/first_sync/multi_table/data fixtures 收口 F5/F6，不借回归扩功能。

## 文件范围

R1：web/src/pages/pipelines/first-task-wizard.tsx、lib API/types、i18n、对应 web tests；
internal/etl/server create/start/submission 与 tests；storage adapters/sqlstore/三 backend migrations/
backup 及 tests；hack 相关完整 UI/data fixture；docs 本迭代、API/runbook/ROADMAP/iterations、changelog。
R2：既有 runner/metrics/source 必需状态接口、server detail、PipelineDetail/Integrity、对应测试/说明。
R3：reconcile/detail、storage summary/retention/backup、Integrity/types/i18n、对应测试/说明。
R4/5：上述范围的必要修复与验收证据。

## 数据、安全与回滚

metadata 状态不进入逐记录热路径，不影响 source position、ACK、checkpoint、DLQ。
业务批次不能因回执/摘要错误被丢弃或推进 checkpoint；错误可见。
凭据使用既有加密，回执与摘要不持久化业务样本；备份保留关联及时间，旧格式可读。
回滚停止任务、备份 metadata 并保留密钥；不删新表/回执/目标数据；旧 UI 回到显式手动操作。
不承诺旧二进制读取新 backup format。

## 测试

先定向 SQL/API/frontend，再 race 与三 backend migration/backup，最后真实 app/UI 与数据故障场景。
使用 hack/container-cli.sh 检测运行时、Go 1.24.13 container 和固定数据库镜像。
最终 source/exact-candidate/Delivery 命令沿用仓库，失败不删 case、不改白名单。

## R3 摘要冻结接口与新鲜度

`verification_summaries` 每 pipeline ID 一条，finished_at 用 RFC3339Nano 文本避免跨 backend 时间精度丢失；同事务比较时间并原子替换，旧 query 不能覆盖新 query。Migration40；portable backup6 完整分页/计数/restore 与 format1–5 读取，pipeline delete 同事务删摘要。Payload ≤256KiB，超限显式503。

`GET .../reconcile/latest` 返回 null 或已保存安全投影；`POST .../reconcile` 保存失败503。安全白名单只含 scope/known counts/verdict/method/schema/time/identity，不含 row samples/digests/endpoint/raw error。运行身份与配置/连接内容用32byte process-random HMAC 修订，避免存可离线字典比对的secret fingerprint；spec version另保存整数。新process必然历史。

默认最多一分钟最近状态。read/write/failed/DLQ、generation/spec/connection/run变化即历史；读取状态/当前连接失败即未知。查询中有观察变化不会报告当前match。GET只做三秒总预算的连接探测，不自动做新内容比较；外部写入不可由运行计数证明，必须重新核验，两端不共享事务快照。

R4 保留原测试名和 whitelist；refresh/read error 的旧“无结果”断言更新为“保存的范围/时间及recent/historical/unknown正确”，符合F4。checkpoint crash fixture三表同一事务产出，以验证同批ACK→checkpoint边界；分散命令在metadata锁前正确fail-closed的旧失败记录保留。start失败用真实HTTP请求门禁与owned测试账号临时改密，不以异步sink outage伪造start失败。
