# dsh-harness 目标耗尽死锁修复报告

## 现象

会话中弹出错误（用户消息原文）：

```
goal "goal-c390424f-adfa-429d-b2c7-3935ccdae2ea" exhausted 3 goal rounds;
increase maxGoalRounds before resuming (gateway/internal)
```

之后该会话的目标（goal）无法继续：UI 的“恢复”按钮和 `/goal resume` 都失败，
`/goal edit` 只能改目标文本、改不了轮数上限，唯一出路是 `/goal clear`（丢失目标历史）。

## 根因（三个叠加缺陷）

运行时版本：DeepSeek Harness 0.1.7-rc.2（desktop profile）。
关键代码位于 app.asar 内 `dsh/node_modules/@deepseek-ai/dsh-goal/lib/index.js` 等。

1. **耗尽后目标停留在 active+armed 边界态。**
   会话日志（session-de7d7d68…，事件序列 629→1080）显示：goal 创建时
   `maxGoalRounds=3`；第 3/3 轮以 `turn/end {kind:"error", PI_AI_ERROR}` 收尾
   （供应商内容策略误判，与目标本身无关）。goal-round-driver 的
   “到达上限→block(round-limit)” 只在下一次 drive tick 执行，而错误收尾路径
   让目标保持在 `phase=active, roundsStarted=3, maxGoalRounds=3`。

2. **resume() 对耗尽目标无条件拒绝，且错误被网关误标。**
   `GoalService.resume()`（index.js:697）在 `roundsStarted >= maxGoalRounds` 时抛
   `GoalError("exhausted N goal rounds; increase maxGoalRounds before resuming",
   "GOAL_INVALID_TRANSITION")`。GoalError 不是 RemoteError，API 网关的
   `rpcFailure()` 兜底把它重新标记为 `gateway/internal`——客户端于是把一次
   普通的领域拒绝当成基础设施故障展示。误导性的错误码让用户以为 app 坏了。

3. **用户没有任何官方途径提高轮数上限。**
   - RPC `goals/edit` 的 wire schema（typert.host.js）**接受** `maxGoalRounds`；
   - 但 `/goal` 命令（dsh-command-goal）的 edit 分支只传 objective；
   - UI GoalBar（dsh-client-ui-goal）的 `onEdit(objective)` 同样只传 objective。
   三个入口里唯一的出口是 `/goal clear`。`commandHint` 甚至主动建议
   “/goal edit <objective> / /goal resume / /goal clear”，全部走不通。

## 修复方案（profile 插件，零运行时文件改动）

新增 `@local/dsh-goal-fix`（安装在 `~/.dsh/profiles/desktop/node_modules/@local/dsh-goal-fix/`），
通过 profile bundles 机制挂载（与现有 task-board 插件同一机制，不触碰 app.asar、
不改签名、不受自动更新影响）：

- **`/goal-rounds <N>` 命令**：经 `goals.edit`（领域层原生支持 maxGoalRounds）
  提高轮数上限，默认自动 `resume` 重新武装目标；`/goal-rounds <N> pause` 只提上限不恢复。
  死锁的官方出口。
- **结构化错误映射**：命令内把 `GOAL_*` 错误码转成 `goal/<code>` 展示，
  不再呈现 gateway/internal。
- **兜底结算**：监听 `agent/status=idle`，发现 active 且 `roundsStarted>=maxGoalRounds`
  的目标时标记 `blocked(round-limit)`，提示信息包含 `/goal-rounds` 用法——
  上游 driver 语义的防御性镜像，保证边界态不长期存活。

### 安装/生效

已编辑 `~/.dsh/profiles/desktop/package.json` 的 bundles 数组追加
`"@local/dsh-goal-fix"`。**重启 DeepSeek Harness 后生效**（Host 进程启动时
装载 profile）。

## 验证（对随产品发布的真实运行时代码）

从 app.asar 提取完整运行时（12307 文件）到 /tmp/dsh-test/rt，用内置 node
（v24.21.0）驱动真代码：

| 测试 | 结果 |
| --- | --- |
| test-goal-domain.mjs — 真实 GoalService+foldGoal 复现死锁序列（armed 态 “already active and armed”、disarmed 态精确复现用户看到的 exhausted 报错），然后 edit cap→resume 成功；journal 重放有效；block→edit→resume 链路 | ✅ ALL PASSED |
| test-plugin.mjs — 插件命令全分支（show/无效输入/上限低于已跑轮数/修复主路径/pause/resume/complete 目标/无目标） | ✅ ALL PASSED |
| test-settlement.mjs — idle 结算：active@limit→blocked(round-limit) 可操作消息；结算后 edit→resume；低于上限时不动作；重放有效 | ✅ ALL PASSED |
| test-profile-boot.mjs — 真实 loadProfileDirectory 装载 desktop profile：5 个 bundle 全部解析，187 行 insert 中 `goal-fix` 行存在 | ✅ PASSED |

启动安全性：`goal-fix` 不在 `requiredStartupEntryIds`
（agent-loop/webserver/modules/connection/headless-runner/acp/sdk-jsonrpc-server），
即使意外失败也只 warn+skip，不会让启动崩溃（对照 dsh-web-search-pro 的崩溃：
那是 bootstrap include 失败）。

## 立即可用的解法（不装插件）

在当前会话直接发一条普通消息让模型执行，或自己跑：

- 提高上限并恢复（推荐）：让模型调用 `update_goal` 带
  `action="edit", max_goal_rounds=10`（tool schema 允许），然后
  `action="resume"`。edit 在 disarmed/边界态都合法，resume 随后成功——
  本修复的 /goal-rounds 就是把这条链路做成了一条人类命令。
- 若目标是 armed 卡死：先 `action="pause"` 再 edit→resume。

## 上游建议（供 dsh-harness 仓库参考）

1. `GoalService.resume()`：耗尽时抛出的 GoalError 应携带 `roundsStarted`/
   `maxGoalRounds` details，并由网关映射为 `goal/*` 而非 gateway/internal；
2. `/goal` 命令与 GoalBar UI 增加 `maxGoalRounds` 编辑入口；
3. goal-round-driver 在 turn/end error 路径上同步结算（block round-limit），
   而不是等下一次 drive tick。
