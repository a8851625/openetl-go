# IT-10 验收记录

状态：`active`；Round: 1/5；当前只执行 T10.1。后续增量尚未执行。
本文件是实际执行时填写的证据矩阵。当前“未执行”不代表 pass，也不代表已经尝试后 skipped。
每次运行后填写确切命令、源码/完整 app 身份、结果与残余，实际结果使用 pass/fail/skip/block。
验收以 [spec](../spec.md) 与 [ROADMAP](../../../ROADMAP.zh.md) 为准。

| Criterion | 实际 evidence（命令/文件/run/版本） | Result | Residual / blocker |
| --- | --- | --- | --- |
| A1 可执行接入/认证步骤 | [T10.1](./t10.1-first-run.md)、smoke-r8：16 checks/exit0/cleanup；401/401/200、加密spec、错key拒绝与原key/凭据恢复 | pass | 最终候选同一app复验归A9 |
| A2 已有100行＋后续增删改 | smoke-r8全字段100/100，CRUD后100/100，重启新增后101/101；native/HTTP NULL实测与整包race | pass | 不扩大认证至其他路径；失败历史记录保留 |
| A3 默认表单/spec往返 | 未执行 | 未执行 | T10.2；无 Transform 首路径、hidden fields、实际 UI |
| A4 安全预检/实际创建启动 | 未执行 | 未执行 | T10.2；权限/旧目标/schema/不可达负向 |
| A5 同一对象的核验入口 | 未执行 | 未执行 | T10.3；当前/未核验/unknown、URL与刷新 |
| A6 当前状态与可比摘要/范围 | 未执行 | 未执行 | T10.3；共同方法probe、FINAL/delete、真实差异 |
| A7 同一故障修复/replay | 未执行 | 未执行 | T10.4；20条DLQ、dry-run不写/不删、真实结果 |
| A8 crash/restart/reset不丢数据 | 未执行 | 未执行 | T10.4；源序/业务键、ack边界、DLQ失败阻断 |
| A9 当前候选与全量门禁 | 未执行 | 未执行 | T10.4；新增first-sync＋全部旧cases、Delivery/strict |

## 每次运行记录

记录 command/exit code、commit、完整 app image config/executable、依赖实际版本、
source position/checkpoint 边界、目标当前读口径、测试数据范围、方法/编码、artifact 与 cleanup。
私钥/token/password/config.Env 和真实业务 payload 不进入此文件或公开 artifact。

## 研究与成熟度

UI-E 用户研究仍 `blocked_external`；本矩阵不记录“3–5人走查已完成”或未测量的≤30/≤10分钟结果。
本轮不自动升级 maturity，不 merge/release，不把观察 executable 或旧候选当成当前完整 app 证据。
