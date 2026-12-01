# IT-11 验收矩阵

2026-11-30：A1–A10全部passed。T11.1–T11.4 delivered，Round: 4/5 closed。
最终当前提交3d944c8的CI46300079932 38/38与Delivery通过；同一native amd64保存候选25 cases、multi130/single108+core17。

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| A1 | [T11.1](./t11.1.md)、同一app multi result/源目标数据 | passed | 固定小型夹具及该路径 |
| A2 | [T11.2](./t11.2.md)、同一app multi47与真实逐表preflight/DDL/collision | passed | 显式三表direct路径 |
| A3 | [T11.2](./t11.2.md)、key/SELECT/版本/排序/INSERT/CREATE/role/outage负向，single40 | passed | 高级授权/transform/mapping仍unknown |
| A4 | [T11.1](./t11.1.md)、同一app multi result/源目标数据 | passed | 固定小型夹具及该路径 |
| A5 | [T11.3](./t11.3.md)、同一app multi70：三表当前共同摘要/真实差异/count-only/unsupported | passed | 静置夹具、非Transform核验 |
| A6 | [T11.3](./t11.3.md)、实际0写入等待/未核验、同UUID直达刷新返回、source/target故障旧report清空；single75 | passed | 观察时刻与当前内容分层，不承诺无重放写入 |
| A7 | [T11.4](./t11.4.md)、同一app multi130：混合4个身份/dry-run零写删/部分3+剩余1/每表正确目标 | passed | 固定三表路径；最终保存候选复验归A10 |
| A8 | [T11.4](./t11.4.md)、运行禁用与409/停止影响确认/users-only resync/其他表数据游标与旧anchor保留/暂停变化恢复 | passed | 共享checkpoint、整管道暂停；不修复任意目标多余行 |
| A9 | [T11.4](./t11.4.md)、ack后checkpoint前SIGKILL/失败DLQ INSERT阻断/重启与reset/三表逐行及当前内容匹配 | passed | at-least-once，业务键/source_order吸收重复 |
| A10 | [T11.4最终收口](./t11.4.md)、[CI38/38](./ci.json)、[candidate](./candidate.json)/[certification25cases](./certification.json)、[实际字节核对](./candidate-byte-verification.log)、[multi130](./candidate-multi-table.json)/[single108](./candidate-first-sync.json)/[core17](./candidate-first-sync-core.json)、[readiness](./candidate-readiness.json)；source/race/三storage/frontend/resource/strict/Delivery全部通过，原24cases保留 | passed | 当前standalone/default显式三表无Transform范围；无maturity升级 |

技术验收无残余。共享checkpoint、at-least-once、业务键/source_order、整管道暂停与目标多余行需另查的边界保持。
UI-E的外部3–5人走查仍blocked_external，owner为产品/研究协调人；内部/Playwright通过不替代用户耗时或理解度证据。
最终源码与根证据已提交/推送至3d944c8及draft PR16；最后验收状态和原始证据回填为本地文档，保持该提交的完整CI结果。
未新增checker或gate allowlist，未merge/release，未自动领取下个roadmap项。
