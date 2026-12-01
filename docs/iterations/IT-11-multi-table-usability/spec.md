# IT-11：多表接入、逐表核验与恢复

> 2026-11-29：用户设置目标“完成下个迭代的任务领取，开发测试验证”，正式授权执行上一轮候选提案。
> 基线 aeb9499433d2b98e7b8e8b3499b674ee170210e1 / v0.2.12-beta.22；2026-11-30 状态 delivered；Round: 4/5 closed，T11.1–T11.4 delivered，第五轮缓冲未使用。

## 结果与范围

应用工程师在现有向导选择同一个 MySQL 数据库的多张真实表，一次配置到独立 ClickHouse 目标，
逐表核验已有数据与后续 CRUD；故障后沿同一 pipeline 完成安全恢复并核对实际结果。

复用一个普通 mysql_snapshot_cdc -> clickhouse 多表 pipeline；standalone/default、SQLite metadata、
ClickHouse HTTP/24.3、无 Transform。不同源表使用真实每表业务键、source_order、版本及删除标记。
验收夹具 orders 100 行/order_id、order_items 50 行/item_id、users 20 行/user_id，另有未选表。

## 必需验收

| ID | 判定 | 证据范围 |
| --- | --- | --- |
| A1 | 在真实 UI 勾选三张表并生成同一普通 spec，默认不编辑 JSON/YAML；单表旧草稿/高级字段不丢失 | descriptor/introspection、spec/API/UI 往返和真实浏览器 |
| A2 | 映射、真实业务键、snapshot 覆盖、版本/删除语义逐表可确认；三表不能意外写到同一固定目标 | 实际配置、preflight 与目标 DDL；故意冲突负向 |
| A3 | 逐表阻断/警告/未知与真实权限/schema/可达性一致；缺主键不得静默转成仅增量或跳过历史 | 缺主键、缺权限、旧目标不兼容和不可达负向；保持已有 blocking/warning 契约 |
| A4 | 三张表初始数据分别到达，随后各表 INSERT/UPDATE/DELETE 到达；未选表不被同步 | 合成 fixture：orders 100 行、order_items 50 行、users 20 行；源/目标按各自业务键核对 |
| A5 | 逐表核验使用 ClickHouse 当前可见状态及共同编码/摘要；相同数据、真实差异、不支持类型分别正确 | 静置 fixture；同数不同内容负向；单表差异；支持范围沿用 IT-10 |
| A6 | 创建、启动、等待数据、已核验与未知分别报告；同一 ID 的直达、刷新和返回保留对象 | 完整 app/UI 及现有生命周期 API，不引入假成功状态 |
| A7 | 对一张表的受控目标错误，DLQ 记录与身份不串表；修复后的 dry-run/replay 和剩余量真实 | 含不同表身份的故障记录；dry-run 不写目标/不删 DLQ；按实际 identity 核对恢复 |
| A8 | 选定表 resync 要求停止并确认暂停其他表的影响；不能借机清空其他表数据或 checkpoint | 现有 resync API/代际隔离；重同步前后核对三张表；不得承诺它修复任意目标多余行 |
| A9 | crash、重启、checkpoint reset/replay 后每张表的数据均可核对，重复按业务键/源序吸收；DLQ 保存失败仍阻断 | 同一 app 候选的真实恢复及失败注入；沿用 checkpointed at-least-once |
| A10 | 新多表 UI/data 证据来自同一保存候选，文档及 metadata 保持声明一致，最终门禁通过 | 相关 unit/race、frontend、UI/data e2e、三 storage 与 exact-candidate/Delivery；不删旧 case、不增 allowlist |


## 交付约束

- Source -> Transform -> Sink 与 YAML/API/UI 同一 spec；保留旧单表、多表高级字段及 secret references。
- 不自动勾选整库、添加新表、授予源权限或在产品内插入演示数据。
- 同一多表 pipeline 共享 checkpoint，sink ack 或 durable DLQ 后才推进；DLQ 保存失败仍阻断。
- at-least-once；重复靠业务键/源序吸收。无跨表原子快照/事务、独立 checkpoint 或零停机 resync 承诺。
- resync 要求停止同一管道，并说明影响其他表；不删目标历史/tombstone 或其他表数据。
- 核验仅按同方法、编码及已支持类型比较当前可见状态；unknown/unsupported 不显示成功。
- 禁止 UI-only 多表语义、临时单表绿灯代替后端多表 preflight，或用累计计数证明数据一致。
- UI-E 外部研究仍 blocked_external，内部/Playwright 不能替代 3–5 名用户或耗时目标证据。
- 不新增 connector、Transform 对账、SQL planner、容量/背压、global redesign、distributed、发布/合并。

## 执行与完成

四个有序增量：T11.1 选表与真实运行；T11.2 逐表预检；T11.3 逐表核验；T11.4 恢复与候选收口。
参考 1 人/40 理想小时，32 小时任务＋8 小时缓冲，非历史 velocity。默认 5 rounds；第五只补必需验收/交接。
仅 A1–A10 全部真实证据通过、文档/候选/最终 source/storage/frontend/Delivery 门禁一致，才可 delivered。
外部 runtime/镜像/浏览器缺失须精确记录 owner 和解除检查；内部实现问题不标外部 blocker。
