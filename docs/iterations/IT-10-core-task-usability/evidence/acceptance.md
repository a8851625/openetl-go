# IT-10 验收记录

状态：`delivered`；Round: 4/5；T10.1–T10.4已交付，A1–A9通过。
本文件记录实际证据；失败历史保留，未做或skipped检查不计为pass。
每次运行后填写确切命令、源码/完整 app 身份、结果与残余，实际结果使用 pass/fail/skip/block。
验收以 [spec](../spec.md) 与 [ROADMAP](../../../ROADMAP.zh.md) 为准。

| Criterion | 实际 evidence（命令/文件/run/版本） | Result | Residual / blocker |
| --- | --- | --- | --- |
| A1 可执行接入/认证步骤 | [T10.1](./t10.1-first-run.md)、smoke-r8；最终CI6同一app/core17项复验401/200、加密spec、错key拒绝与原key/凭据恢复，exit0/cleanup | pass | none |
| A2 已有100行＋后续增删改 | smoke-r8全字段100/100，CRUD后100/100，重启新增后101/101；native/HTTP NULL实测与整包race | pass | 不扩大认证至其他路径；失败历史记录保留 |
| A3 默认表单/spec往返 | [T10.2](./t10.2-config.md)、ui-r7 37/37；最终CI6同一app复验真实连接/PK/空Transform、UI/API/draft往返、普通/高级各100行 | pass | none |
| A4 安全预检/实际创建启动 | ui-r7：无PK/NULL/旧engine/缺列/权限400、不可达200 warning；创建与start failed分开；HTTP/secret/race | pass | 不改变at-least-once或升级maturity |
| A5 同一对象的核验入口 | [T10.3](./t10.3-verification.md)、UI r3；最终CI6复验同一ID创建/直达/刷新/返回、未核验/unknown、失败清除旧结果 | pass | none |
| A6 当前状态与可比摘要/范围 | UI r3 73/73、实际SQL probe8行；最终CI6同一app复验100/100 CRUD/reset/native、同方法/编码、真实差异、缺表/列/读失败/JSON unsupported与count-only | pass | 仅已声明类型和范围 |
| A7 同一故障修复/replay | [T10.4](./t10.4-recovery.md)、r12及最终CI6：20条确切orders/稳定fault，dry-run不写不删；19完成/1保留再补1，UI/API/metric/剩余一致 | pass | none |
| A8 crash/restart/reset不丢数据 | r12及最终CI6完整app/core108+17；两次SIGKILL、DLQ INSERT失败阻断、最终123/123；native schema drift/reset/replay及七path/28 checks通过 | pass | at-least-once；源序/业务键吸收重复 |
| A9 当前候选与全量门禁 | [CI6 46193699649](https://github.com/a8851625/openetl-go/actions/runs/46193699649)，HEAD cad456ec2104a213144ddeef668a457bac29a955：37/37 jobs、source/三storage/frontend/candidate/Delivery全部success；同一保存候选24场景/七path/108+17与readiness通过；CI5完整原始包/实际exe字节核对及root/path同字节更新，本地strict通过 | pass | 技术验收none；UI-E外部研究另列 |

## 每次运行记录

记录 command/exit code、commit、完整 app image config/executable、依赖实际版本、
source position/checkpoint 边界、目标当前读口径、测试数据范围、方法/编码、artifact 与 cleanup。
私钥/token/password/config.Env 和真实业务 payload 不进入此文件或公开 artifact。

## 研究与成熟度

UI-E 用户研究仍 `blocked_external`；本矩阵不记录“3–5人走查已完成”或未测量的≤30/≤10分钟结果。
本轮不自动升级 maturity，不 merge/release，不把观察 executable 或旧候选当成当前完整 app 证据。
