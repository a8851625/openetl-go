# IT-11 验收矩阵

A1/A4由T11.1真实27项multi与单表回归证据通过，其余逐轮验证，不用计划作为通过。

| Criterion | Evidence | Result | Residual |
| --- | --- | --- | --- |
| A1 | [T11.1](./t11.1.md)、同一app multi result/源目标数据 | passed | 固定小型夹具及该路径 |
| A2 | [T11.2](./t11.2.md)、同一app multi47与真实逐表preflight/DDL/collision | passed | 显式三表direct路径 |
| A3 | [T11.2](./t11.2.md)、key/SELECT/版本/排序/INSERT/CREATE/role/outage负向，single40 | passed | 高级授权/transform/mapping仍unknown |
| A4 | [T11.1](./t11.1.md)、同一app multi result/源目标数据 | passed | 固定小型夹具及该路径 |
| A5 | [T11.3](./t11.3.md)、同一app multi70：三表当前共同摘要/真实差异/count-only/unsupported | passed | 静置夹具、非Transform核验 |
| A6 | [T11.3](./t11.3.md)、实际0写入等待/未核验、同UUID直达刷新返回、source/target故障旧report清空；single75 | passed | 观察时刻与当前内容分层，不承诺无重放写入 |
| A7 | pending | unverified | 对应增量实际执行 |
| A8 | pending | unverified | 对应增量实际执行 |
| A9 | pending | unverified | 对应增量实际执行 |
| A10 | pending | unverified | 对应增量实际执行 |
