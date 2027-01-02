# v0.2.13 正式发布评估

本次用户授权发布 standalone 正式版；最终 source/tag 与同产物读回以 [发布证据](./stable-0.2.13-certification.md) 为准。历史 GA 评估保留，不能继承其旧 SHA、旧镜像或旧到期证书。当前状态 active，尚未发布。

| 发布门槛 | 现有基线 / 最终要求 | 状态 |
| --- | --- | --- |
| PR-0/1/2、首次任务与健康/升级恢复 | 已交付；最终完整 source/frontend/storage/production gates 不得缺失 | 最终认证待执行 |
| 两条主路径当前版本真实故障认证 | 独立正式候选的七 paths、全部 mandatory cases 和 16 connector records，精确 source/binary/image 绑定 | 最终认证待执行 |
| 三 SQL backend conformance/upgrade/backup/restore | 原 conformance 和 beta.27 演练保留；增加官方上一正式版 v0.2.9 初始化/升级/恢复/旧物理备份回滚 | 最终认证待执行 |
| 生产默认值与资产安全 | 保留原 production/asset gate；固定镜像、必填 token/密钥/TLS，无镜像 latest；正式 Release 状态严格校验 | 最终认证待执行 |
| 残余边界与真实发布 | 冻结 release-notes-0.2.13.md；17 资产、两个 GHCR 别名及 config/layers/executable 独立读回 | 最终认证待执行 |

最终全部通过后可声明 v0.2.13 standalone 正式版本及经认证路径；不外推为 distributed production ready 或所有 connector 组合生产可用。MaxCompute 保持 experimental/writer-disabled；UI-E 缺参与者仍 blocked_external，不能宣称用户成功率或耗时指标改善。默认 at-least-once、单点、非原子 fanout、源历史与业务键/版本重放吸收边界不变。
