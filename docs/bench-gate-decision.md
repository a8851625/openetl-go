# Resource Baseline 门禁：warning → blocking 决策记录

> 历史决策说明（2026-11-29）：本文保留2026-11-09的观测与未决结论；当前 v3 计量、体积灰度与已执行决策见 [IT-9 验收](./iterations/IT-9-resource-metrics/evidence/acceptance.md)。

> 日期：2026-11-09
> 基线 commit：`e28a740d6e4c7c1265a00403e7797f754234bf2b`（本地 `main` HEAD，tag `v0.2.12-beta.21`）
> 执行者：bench-gate-decision（受 Lead 委派的记录任务；未修改任何 workflow、门禁行为或基线脚本）
> 状态：**决策 = 暂不可决（not decidable yet）**，但**不是**因为缺少观测——观测已有 14 次有效运行；不可决的
> 原因是**观测本身存在两个必须先修的口径缺陷**（见 §4.2、§4.3），在这两个缺陷修掉之前，"噪声"这个量
> 在 CI 上的定义是不稳定的，据此定阈值会把错误固化进门禁。

本文只做记录与判定，不改代码。所有事实性陈述均给出 `file:line` 或实际命令/实际拉取到的数据。

---

## 1. 问题

`docs/ga-assessment-2026-09-16.md:20` 把移除项目级 `beta` 的第三个阻断项写成：

> 完成一个版本周期的 CI 观测预算噪声量化（resource-baseline warning→blocking 决策）。

对应的 CI 作业 `.github/workflows/_gate.yml:279-308` 的注释（`:276-278`）说明当前是 warning 模式：

```
# IT-3/T3.7: resource-baseline regression gate. WARNING MODE for the first
# version cycle: valid measurements over budget warn. Failed/missing
# measurements fail this job and therefore the aggregated gate.
```

所以待决的问题是：**一个版本周期的观测跑完之后，资源预算应当升级为 blocking，还是维持 warning？**

`docs/ROADMAP.zh.md:2422`（RA-8 验收 4）把这件事写成可选项：

> 4. 回归阈值接入 CI，可触发失败（允许先以 warning 模式运行一个版本周期）。

`docs/iterations/IT-3-integrity-capacity/tasks.md:254`（Round 5 的 Non-goals）明确把升级决定推给后续：

> Non-goals: 阈值不转为 blocking（需一个版本周期噪声量化后另行决定）。

`docs/iterations/IT-4-ga-closeout/tasks.md:114` 再次把它列为残留项。本文就是这一项要求的决策记录。

---

## 2. 当前门禁的实际行为（含 file:line 证据）

### 2.1 warning 不会让 gate 失败

- 预算超限只打印 `::warning::`，`--check` 仍然 `return 0`：`hack/bench_baseline.py:581-584`
  （循环打印 warning 后 `print("Baseline measurements valid; ...")` 并 `return 0`）。
- 因此 `bench-baseline` job 的成功与否**与超预算无关**。`_gate.yml:296` 的
  `python3 hack/bench_baseline.py --check ...` 步骤在超预算时退出码为 0。
- 但 job 的成功**与测量有效性有关**：`gate-passed` 要求每个 job `result == "success"`
  （`_gate.yml:334-347`，`GATE_ALLOWLIST` 默认为空 `_gate.yml:331`，豁免须登记
  `docs/release-checklist.md:34-45`，该表当前为 `(none)`）。

### 2.2 哪一类失败会让 job 失败

`validate_result()`（`hack/bench_baseline.py:105-171`）先做严格校验，再算预算：

| 情形 | 行为 | 证据 |
| --- | --- | --- |
| `status != "passed"` / `schema_version != 2` / `scope` 不符 | 抛 `MeasurementError` → 退出码 1 | `:108-109` |
| 缺 commit / 缺 source sha256 | 抛错 | `:110-111` |
| 硬件非 linux、缺 cpus/memory | 抛错 | `:112-114` |
| 构建 tag 矩阵不全（必须 default/extism/nolua/extism-nolua） | 抛错 | `:116-117` |
| 镜像缺 id / 架构与 runtime 不一致 | 抛错 | `:118-121` |
| runtime 不是 UID 1001 / 非 production / TLS 未验证 | 抛错 | `:127-129` |
| cold/restore trial 数量与 `parameters.trials` 不符 | 抛错 | `:134-135` |
| trial 值非正、非有限、字符串、布尔 | 抛错 | `:63-66`、`:136-145` |
| 恢复后 pipeline/checkpoint 数或 identity 不符 | 抛错 | `:146-149` |
| 清理失败 | 抛错 | `:558-559` |
| **合法测量但超预算** | **只 `::warning::`，退出码 0** | `:162-171`、`:581-584` |

`--check` 的入口：`hack/bench_baseline.py:573`（参数定义）、`:575-584`（执行与返回码）。
测量阶段的失败（构建失败、健康检查未就绪、恢复对账失败）由 `main()` 里
`bench.result["status"] = "failed"` 捕获并 `return 1`（`:602-616`），所以这类失败**会**让 job 失败。

### 2.3 阈值是硬编码的绝对常量，不是从基线派生

`hack/bench_baseline.py:162-169`：

```python
# Observation budgets, not percentage regressions against withdrawn numbers.
measurements = {
    "default binary MiB": (..., 80),
    "default image MiB": (..., 200),
    "median start-to-health seconds": (..., 5),
    "median idle RSS MiB": (..., 250),
    "median restored start-to-health seconds": (..., 5),
}
```

- 五个阈值是**字面量常量**，没有任何 CLI 参数或环境变量可以覆盖：`argparse` 全部参数见
  `:564-573`，无 threshold/budget 选项；`os.environ` 只用于 `CONTAINER_CLI`（`:565`）和
  `BENCH_OUT_DIR`（`:588`）。
- 它们是**绝对上界**，注释（`:162`）明确说明"不是对已撤回数字的百分比回归"。也就是说，阈值
  与任何一次记录的基线测量值无关——即使把基线整体换成新数字，阈值也不会跟着动。
- `docs/resource-baseline.md:210-217` 用文字重复了同一组数字，并写明"合法超预算只发
  `::warning::`"，以及"仍需一个版本周期的噪声测定才能把超预算改为阻断"（`:216-217`）。

### 2.4 artifact 上传是 always-run

`_gate.yml:297-308`：`if: always()`，`if-no-files-found: error`，`include-hidden-files: true`，
上传 `baseline-run.log` 与 `.bench-out/current/*.{json,jsonl,log}`。
这很关键：**即使测量失败，原始 `result.json` 也会被保留**，所以失败运行同样可审计
（本次实测确认，见 §3.2）。

### 2.5 哪些东西没有被 CI 覆盖

- `.github/workflows/_gate.yml` 里**没有** `capacity` 相关步骤（`grep -n "capacity"
  .github/workflows/_gate.yml` 无输出）。`hack/bench-capacity.sh` / `hack/bench_capacity.py`
  只在本地跑过，未进门禁。所以"观测预算"这 5 项是门禁覆盖的全部内容。
- `hack/bench-baseline.sh` 只有 8 行，是 `hack/bench_baseline.py` 的薄封装
  （`hack/bench-baseline.sh:5-8`），容器 CLI 由 `hack/container-cli.sh` 选择。

---

## 3. 已有什么证据

### 3.1 仓库内归档的实测运行（docs/evidence 下）

`find docs/evidence/it3-baseline-20260909 docs/evidence/it3-baseline-20260916 -type f` 的实际结果：

| 目录 | 文件 | 测的是什么 | 日期 | commit | 硬件 |
| --- | --- | --- | --- | --- | --- |
| `it3-baseline-20260909/` | `result.json`、`manifest.json`、`source-files.json`、`fixture-state.json`、`commands.jsonl`、`backup-resource.json`、`restore-cli-{0,1,2}-resource.json`、`pack-build.log`、`parser-tests.log`、`linux-meter-tests.log`、`raw-logs.zip` | packaging/startup/idle RSS/offline restore（schema v2，`scope=packaging-startup-restore`） | 2026-09-09T14:04:45Z | `387daf07a3f38ea3f24b72060be16c16c59bcea5`（`dirty: true`） | linux/arm64，Podman 5.8.4，5 vCPU，16.7 GB |
| `it3-baseline-20260916/` | `baseline-result.json`、`capacity-result.json`、`manifest.json` | 同上 + 3 条生产路径吞吐 + 三 backend 并发曲线 | 2026-09-16T15:26:44Z / 15:43:20Z | `ccc6df1e9d76988087de40169e684f64ed8baddb`（`dirty: false`） | linux/arm64，Podman 5.8.4，5 vCPU |

两次运行的 harness 哈希与当前工作树**完全一致**（实测 `shasum -a 256` 对照
`result.json` 的 `harness_sha256` 字段，四项全等），所以这两个归档的测量脚本与当前脚本是同一份。

**关键点：这两次都是 arm64 + Podman 的本地 VM，不是 CI runner。** CI 跑的是
`ubuntu-latest` + Docker（`_gate.yml:281`、`:294`），架构是 amd64。按
`docs/resource-baseline.md:204-205`（Regression policy 第 1 条）"只能在同一架构与硬件类别间比较"，
这两个归档**不能**作为 CI 噪声的样本。

补充：`docs/evidence/it3-baseline-20260916/manifest.json` 与
`docs/resource-baseline.md:143-144` 声称该目录含"per-case files and server logs"，但
`capacity-result.json` 里 `cases[0].observation_file = "path-0-r0-observation.json"`、
`server_log = "path-0-r0-server.log"`，这两个文件**在磁盘上不存在**
（`os.path.exists` 返回 False；目录实际只有 3 个文件）。这是既有文档与归档之间的不一致，
不属于本次任务范围，但会影响"证据完整"的判定，记录在此供 Lead 处置。

### 3.2 CI 上真实发生的观测运行（本次新增核查，此前无人汇总）

GitHub Actions 的 job 结果与 artifact 均可公开读取（`gh api` 已认证）。实测命令与结果：

```
gh api repos/a8851625/openetl-go/actions/runs/<run_id>/jobs
gh api repos/a8851625/openetl-go/actions/artifacts/<artifact_id>/zip
```

在 `d3221d9`（2026-09-11T21:42+0800，引入 `bench-baseline` job）之后，含该 job 的 run 共 **17 个**，
其中 **14 个成功产出了有效 `result.json`**，**3 个失败**。逐个如下（`created` 为 run 创建时间，
commit 为 CI 侧 `result.json` 的 `source.commit`，已与 run 的 `head_sha` 核对一致）：

| # | run id | commit | 工作流 | 触发 | bench 结果 | 备注 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 34611603558 | `6b7f5e522` | Test | push | **failure** | `error: [Errno 2] No such file or directory: 'rg'` |
| 2 | 34611610993 | `6b7f5e522` | Release Beta Container | tag | **failure** | 同上 |
| 3 | 34611611048 | `6b7f5e522` | Release | tag | **failure** | 同上 |
| 4 | 34612614684 | `81ab3d83f` | Test | push | success | 有效 |
| 5 | 34612636838 | `81ab3d83f` | Release | tag | success | 有效 |
| 6 | 34612636921 | `81ab3d83f` | Release Beta Container | tag | success | 有效 |
| 7 | 34614181153 | `5c9fe242a` | Test | push | success | 有效 |
| 8 | 34614195007 | `5c9fe242a` | Release Beta Container | tag | success | 有效 |
| 9 | 34614195014 | `5c9fe242a` | Release | tag | success | 有效 |
| 10 | 34616943770 | `92bbb920a` | Test | push | success | 有效 |
| 11 | 35748755916 | `dc1aab48f` | Test | push | success | 有效 |
| 12 | 35748775292 | `dc1aab48f` | Release Beta Container | tag | success | 有效 |
| 13 | 35748775310 | `dc1aab48f` | Release | tag | success | 有效 |
| 14 | 35750985097 | `fed3d27b6` | Test | push | success | 有效 |
| 15 | 42542843252 | `e28a740d6` | Test | push | success | 有效 |
| 16 | 42542865524 | `e28a740d6` | Release | tag | success | 有效 |
| 17 | 42542865547 | `e28a740d6` | Release Beta Container | tag | success | 有效 |

前 3 个失败已由 `81ab3d8`（"fix(ci): install ripgrep for the resource baseline gate"，
2026-09-11T22:51+0800）修复，该提交在 job 里加了 `_gate.yml:287-288` 的 apt 安装步骤。

**覆盖的版本周期**：14 次有效观测跨 `v0.2.12-beta.19`（`5c9fe24`）、`beta.20`（`dc1aab4`）、
`beta.21`（`e28a740d6`）三个 tag，时间从 2026-09-11T14:51Z 到 2026-11-09T00:58Z，
约 **59 天**。按"一个版本周期"的字面要求，**观测次数与时间跨度都已满足**。

**同一测量重复观测次数**（这是噪声量化的核心）：

| 分组 | 有效观测次数 | 说明 |
| --- | --- | --- |
| `81ab3d83f` | 3 | Test / Release / Release-Beta 三个 workflow 各一次，同一 commit 同一 source sha256 |
| `5c9fe242a` | 3 | 同上 |
| `dc1aab48f` | 3 | 同上 |
| `e28a740d6` | 3 | 同上 |
| `92bbb920a` | 1 | 仅 Test |
| `fed3d27b6` | 1 | 仅 Test |
| **合计** | **14** | 6 个不同 commit |

即：**同一源码、同一测量、重复观测最多 3 次**；跨 6 个 commit 共 14 次。每次观测内部还有
3 个 cold trial + 3 个 restore trial + 15 个 idle 样本（`hack/bench_baseline.py:567-569` 的默认值）。

**预算警告次数：14 次有效观测中，`warnings` 字段全部为 `[]`，即累计 0 次超预算。**
（逐 run 读取 `.bench-out/current/result.json` 的 `warnings` 字段确认。）

### 3.3 CI 实测的五个受预算约束量的分布（14 次有效观测）

数值全部来自上述 artifact 的 `result.json`，未做任何估计：

| 量 | 预算 | n | min | max | mean | sd | CV | 最差值距预算 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| default binary MiB | 80 | 14 | 63.4650 | 63.9572 | 63.5973 | 0.1994 | 0.31% | 1.25× |
| default image MiB | 200 | 14 | 45.2355 | 137.8449 | 117.8617 | 39.3597 | 33.39% | 1.45× |
| median start-to-health s | 5 | 14 | 0.2631 | 0.3244 | 0.2956 | 0.0186 | 6.28% | 15.41× |
| median idle RSS MiB | 250 | 14 | 50.2969 | 53.4414 | 52.6426 | 1.1830 | 2.25% | 4.68× |
| median restored start-to-health s | 5 | 14 | 0.2638 | 0.3504 | 0.3017 | 0.0206 | 6.83% | 14.27× |

同一 commit 内的 3 次重复（真正的"重复观测"）：

| commit | binary MiB | image MiB | cold median s | idle median MiB | restore median s |
| --- | --- | --- | --- | --- | --- |
| `81ab3d83f` | 63.4650 ×3（span 0%） | 137.5682 ×3（0%） | 0.2757–0.3244（span 15.9%） | 53.1211–53.3242（0.4%） | 0.2800–0.3504（22.7%） |
| `5c9fe242a` | 63.4650 ×3（0%） | 137.5682 ×3（0%） | 0.2895–0.3090（6.6%） | 52.9531–53.1875（0.4%） | 0.2966–0.3138（5.7%） |
| `dc1aab48f` | 63.5588 ×3（0%） | 137.8449 ×3（0%） | 0.2879–0.3076（6.7%） | 53.2930–53.4414（0.3%） | 0.2860–0.3146（9.6%） |
| `e28a740d6` | 63.9572 ×3（0%） | 45.2355–45.2356（≈0%） | 0.2631–0.3160（18.2%） | 50.2969–50.7227（0.8%） | 0.2638–0.3164（18.2%） |

**观察**：体积类（binary/image）在同一源码下几乎完全确定；时间类（startup/restore）在同源码下
有 6–23% 的 run 间波动，且单次运行内 3 个 trial 的极差更大（cold 平均 25.9%、最大 114.7%；
restore 平均 18.7%、最大 90.8%），idle RSS 单次运行内极差平均仅 0.67%。

---

## 4. 噪声量化还缺什么

### 4.1 结论先行

**按字面要求，"同一测量的重复观测次数"已经不缺：有 14 次，其中同 commit 重复 3 次 × 4 组。**
所以 GA 阻断项 #3 描述的前提（"完成一个版本周期的观测"）在数据层面是成立的。

**真正缺的是：这批观测里有两处口径缺陷，使得"噪声"本身不可信，因此现在定阈值不安全。**
下面两条是我在核查中发现、且**必须由 Lead 决定如何处理**的实质问题。

### 4.2 缺陷一：image 体积的口径在 Docker 29 上发生了变化（影响最大）

`hack/bench_baseline.py:74` 用 `raw["Size"]`（即 `docker image inspect .Size`）作为 image 体积。
实测 14 次观测中，Docker 28.0.4 与 29.4.2 给出的语义明显不同：

| 引擎 | n | image MiB | 同时的 binary MiB | image < binary？ |
| --- | --- | --- | --- | --- |
| Docker 28.0.4 | 11 | 137.5682–137.8449 | 63.4650–63.5588 | 否 |
| Docker 29.4.2 | 3 | 45.2355–45.2356 | 63.9572 | **是**（45 MiB 的镜像装 64 MiB 的二进制） |

同时，base image 的 `Size` 也整体塌缩（例如 `golang:1.24-alpine` 从 250.2 MiB 变成 79.4 MiB，
`node:20-alpine` 从 129.4 MiB 变成 46.1 MiB），而镜像 id/digest 仍然是正常 sha256。
**一个 45 MiB 的镜像不可能包含 64 MiB 的二进制**，这说明 Docker 29 的 `.Size` 语义（或
containerd image store 下的计数方式）与 28 不同，而不是产品真的变小了。

后果：`default image MiB` 这一项的观测值在 2026-11-09 发生了 **-67%** 的阶跃，
其 CV 高达 33.39%，**完全由引擎版本切换造成，不是真实波动**。若在此时按现有数字定 blocking 阈值：
- 若沿用 200 MiB 上界 → 新引擎下永远不可能触发（4.42× 余量），门禁形同虚设；
- 若按新观测收紧到比如 60 MiB → 旧引擎 runner 上会立刻误报。

这是**当前不能转 blocking 的首要理由**。

### 4.3 缺陷二：`source.dirty` 恒为 `true`，且由 job 自己造成

`hack/bench_baseline.py:249-251` 用 `git status --porcelain` 判断 `dirty`。
但 `_gate.yml:294` 把测量输出 `tee` 到仓库根目录的 `baseline-run.log`，
而该文件名**不在** `.gitignore`（实测 `git check-ignore -v baseline-run.log` 返回非零；
`.gitignore:59` 只忽略 `.bench-out/`）。

实测三个 artifact 的 `command-003.log`（即 `git status --porcelain` 的输出）内容都是：

```
?? baseline-run.log
```

所以 14 次观测的 `source.dirty` **全部为 `true`**，且这个 `true` 不代表源码有任何未提交改动，
只是 job 自己的日志文件。后果：证据的"干净源码"信号失效——无法用它区分"CI 跑的是纯净
commit"与"本地带着脏工作树跑"。这不影响体积/时间数值本身，但削弱了 provenance 的可审计性，
且与 `docs/resource-baseline.md:17-18`（"snapshots the current build inputs (including dirty
implementation files)"）的表述叠加后，会让读者误判。

**已修复（2026-11-09）**：`.gitignore` 新增 `/baseline-run.log`。实测
`git check-ignore -v baseline-run.log` 现已命中 `.gitignore:46`，后续 `bench-baseline`
job 的 `source.dirty` 将反映真实工作树状态。此修复不改 workflow、不改脚本，只让 job 自己
写的日志不再被误判为源码改动。历史 14 次观测的 `source.dirty` 仍为 `true`（已归档，不可
追溯修改），但该项不是体积/时间阈值的依据，不影响本文件其余结论。

### 4.4 缺陷三：`source-files.json` 的指纹不可复现（次要）

同一 commit 的 3 次重复运行，`source.sha256`（479/494/525 个构建输入的内容哈希）相同，
但**二进制 sha256 每次都不同**（例如 `81ab3d83f` 三次为 `4e72b8b5…` / `595240ce…` / `0f276101…`，
字节数完全相同）。这说明构建本身不是 bit-reproducible（Go 构建路径/时间戳等因素），
**体积确定但内容不确定**。这本身不阻塞决策，但意味着"用 hash 证明两次测的是同一个产物"这条
路走不通，只能靠字节数比较。若将来要收紧到百分比阈值，需要先确认构建可复现性。

### 4.5 尚未覆盖的项

- **`capacity` 系列未进门禁**：吞吐/并发曲线只在本地跑过（§2.5）。若 blocking 化只覆盖 5 项
  packaging/startup 指标，那么 RA-8 里"sqlite 拐点"这类真正会退化的指标仍然无人看守。
  这一点应在决策时明确 scope，避免"升级为 blocking"被误读为"容量也守住了"。
- **`amd64` 与 `arm64` 的证据不可混用**：`docs/resource-baseline.md:204-205` 要求同架构比较。
  当前 CI（amd64）与归档（arm64）分属两类，`docs/resource-baseline.md:92-114` 的表是 arm64 的，
  不能直接当作 CI 的期望值。

### 4.6 因此，"噪声"还缺的确切内容是

不是"再跑 N 次"，而是：

1. 把 `default image MiB` 的计量改成**引擎无关**的口径（例如固定 `--format` 输出、
   或改用 layer 展开后的大小、或在 CI 里 pin Docker 版本），然后重跑；
2. 修掉 `baseline-run.log` 污染 `git status` 的问题（加 `.gitignore` 或把日志写到
   `.bench-out/` 下），使 `source.dirty` 恢复语义；
3. 在上述两项修好之后，**重新累积至少 3 个同 commit 的重复观测**（现有 3 次的样本量本身也偏小，
   见 §5 的解除条件）。

---

## 5. 决策

### 5.1 结论

**暂不可决（not decidable yet）——维持 warning 模式，不升级为 blocking。**

具体地：

- **不**升级为 blocking。理由不是"观测不够"，而是 §4.2 的 image 计量口径在观测期内发生了
  引擎导致的阶跃，以及 §4.3 的 `dirty` 恒真。基于这批数字定阈值会把错误固化。
- **不**维持"永远 warning"的默认沉默。应把本记录作为**有明确解除条件的未决状态**，
  而不是继续让 `_gate.yml:276-278` 的注释无限期地宣称"第一个版本周期"。
- **不**建议现在就删掉 warning 模式——warning 模式在 14 次观测中产生了 0 次噪声告警
  （§3.2），说明现有 5 个绝对上界设置得足够宽松，**没有造成 CI flaky**，这一点是正面的，
  可以直接作为"warning 模式安全"的证据。

### 5.2 解除条件（必须逐条满足才可再议）

| # | 条件 | 验收方式 |
| --- | --- | --- |
| 1 | image 体积改为引擎无关计量，或 CI 固定 Docker 版本 | 同一 commit 在 28.x 与 29.x 上得到一致量级 |
| 2 | `baseline-run.log` 不再污染 `git status` | CI 的 `source.dirty` 为 `false` |
| 3 | 修复后累积 ≥3 个同 commit 的重复观测，且 ≥2 个不同 commit | 新的 artifact 序列 |
| 4 | 每个受预算约束量的 run 间 CV 与单次运行内 trial 极差被记录 | 本文件 §3.3 表格按新数据重填 |
| 5 | 明确 blocking 的 scope（仅 5 项 packaging，还是含 capacity） | 本文 §4.5 |

**记录在哪**：观测继续以 `resource-baseline-<run_id>` artifact 形式留在 GitHub Actions；
决策所需的汇总表**追加在本文件 §3.3 与 §5.2**，不新开文件。若 Lead 希望单独归档，
建议 `docs/evidence/bench-gate-<日期>/` 存放导出的 `result.json` 与汇总 CSV，
但**本任务不创建该目录**（避免制造未经审阅的证据目录）。

### 5.3 若维持 warning，注释需要更新（不在本任务范围）

`_gate.yml:276-278` 的注释说 "WARNING MODE for the first version cycle"。该表述现在与事实不符：
版本周期已跑完（beta.19→beta.21，59 天，14 次观测）。建议由 Lead 把注释改为引用本文件的
未决状态。**本任务按要求未修改 workflow 文件。**

---

## 6. 若将来升级 blocking：升级步骤与回滚方式

以下为**预案**，本次不执行。

### 6.1 升级步骤

1. **改判定逻辑，不改测量逻辑**。`hack/bench_baseline.py:170-171` 目前无条件返回 warning 列表；
   升级时应新增一个显式的 blocking 开关（例如 `--enforce-budgets`），`main()` 在
   `:575-584` 的分支里于有 warning 时 `return 1`。**不要**直接把 `:162-169` 的常量调紧——
   那会同时改变 warning 与 blocking 的语义，无法灰度。
2. **先扩样再收紧**。阈值应先按 §5.2 条件 3 的数据算出（例如 `mean + k·sd`，k 取多少需在
   记录中写明），而不是沿用当前的圆整数字（80/200/5/250/5）。当前数字没有任何推导过程，
   属于"初始绝对上界"（`:162` 的注释自认）。
3. **分项灰度**。建议先只对**体积类**（binary/image）启用 blocking，因为它们的 run 间
   span 为 0%（§3.3）；时间类（CV 6.3%/6.8%，单次运行内极差可达 114%）先保持 warning。
   一次性把 5 项全转 blocking，会把已知的计时抖动直接变成 CI 红。
4. **同步更新**：`_gate.yml:276-278` 注释、`:280` 的 job 名（`Resource Baseline (warning)`）、
   `docs/resource-baseline.md:210-217`、`docs/release-checklist.md` 的 §1b 说明，
   以及 `docs/ROADMAP.zh.md:2422` 的验收状态。
5. **验证**：在合并前用一个**故意超预算**的假 `result.json` 跑 `--check --enforce-budgets`
   确认退出码为 1（`hack/test_bench_baseline.py:122-136` 已有同类模式可扩展）。

### 6.2 回滚方式

- **单次回滚**：把 `--enforce-budgets` 从 `_gate.yml:296` 去掉，即回到 warning。这是纯
  workflow 单行改动，不涉及测量逻辑，回滚成本最低。
- **紧急回滚**：`GATE_ALLOWLIST` 加 `bench-baseline`（`_gate.yml:331`）可让聚合门禁放过该 job，
  但**必须**同时在 `docs/release-checklist.md:40-42` 的表格登记 reason/owner/re-review date，
  否则按 `:44-45` 属于"undocumented silent skip"。
- **回滚不改变数据语义**：整个门禁只读 `result.json`，不写生产状态，回滚无数据风险。

---

## 7. 对 GA 判定（ga-assessment 阻断项 #3）的影响

`docs/ga-assessment-2026-09-16.md:20` 的原文是：

> 3. 完成一个版本周期的 CI 观测预算噪声量化（resource-baseline warning→blocking 决策）。

按本记录：

| 子要求 | 状态 | 依据 |
| --- | --- | --- |
| 完成一个版本周期的观测 | ✅ **已满足** | 14 次有效观测，跨 beta.19/beta.20/beta.21 三个 tag，59 天（§3.2） |
| 噪声量化 | ⚠️ **部分满足** | 数值已量化（§3.3），但 image 项受引擎口径污染、`dirty` 恒真，量化结论不可用于定阈值（§4.2、§4.3） |
| warning→blocking 决策 | ✅ **已作出** | 结论为"暂不可决 + 维持 warning + 明确解除条件"（§5） |

**对阻断项 #3 的判定：本项从"未开始"推进到"已决策为暂不可决，且解除条件可验证"。**
它**不应当**被标记为"完成"——因为 blocking 升级尚未发生，且 §4.2/§4.3 的修复是升级的前置条件。
但它也**不应继续被描述为"没有做噪声量化"**：观测与量化都已实际发生，缺的是两项口径修复。

因此对项目级 `beta` 的影响是：**阻断项 #3 仍然是阻断项，但其性质从"未开展的工作"变成
"已定位的两个具体缺陷 + 一个已记录的决策"**。这与另外两个阻断项（#1 发布候选 commit 重认证、
#2 distributed 形态重验）不同——那两项是纯执行缺口，本项现在有明确的、可验证的收敛路径。

**不建议**因为本文而移除 `beta`。**建议**把 §5.2 的条件 1、2 作为独立的 bounded follow-up
排入 ROADMAP（本文不改 ROADMAP，按任务约束由 Lead 决定）。

---

## 附：本次核查实际执行的命令（可复现）

```bash
# 门禁行为
grep -n "" .github/workflows/_gate.yml            # 279-308 bench-baseline, 310-347 gate-passed
grep -n "" hack/bench_baseline.py                 # 105-171 validate_result, 162-169 budgets
grep -n "" hack/test_bench_baseline.py            # 12 个 test 方法
grep -n "" docs/resource-baseline.md              # 202-217 regression policy

# 归档证据
find docs/evidence/it3-baseline-20260909 docs/evidence/it3-baseline-20260916 -type f
shasum -a 256 hack/bench-baseline.sh hack/bench_baseline.py \
  hack/cmd/process-measure/main.go hack/cmd/process-measure/main_test.go
# 与 result.json 的 harness_sha256 逐项一致

# CI 观测（本次新增）
gh api repos/a8851625/openetl-go/actions/runs/<run_id>/jobs
gh api repos/a8851625/openetl-go/actions/artifacts/<artifact_id>/zip   # 17 个 artifact
# 逐 run 读取 .bench-out/current/result.json 与 command-003.log

# 污染确认
git check-ignore -v baseline-run.log              # 返回非零 → 未被忽略
```

**未执行**（按任务约束）：`hack/bench-baseline.sh`、`hack/bench_capacity.sh`、`go test`、
任何容器命令。本机 `registry-1.docker.io` 与 `proxy.golang.org` 均连接超时（实测
`curl -m 8` 返回 000），但 `api.github.com` 可达，故 CI 历史可查、基准不可跑。

**未修改**：除本文件外未改动任何文件（`.github/workflows/_gate.yml`、
`docs/ROADMAP.zh.md`、`docs/iterations/README.md`、`docs/resource-baseline.md` 均未被本任务改动）。

> **并发编辑提示**：撰写本文期间，工作树中有其他 agent 在同时编辑
> `docs/ROADMAP.zh.md`、`docs/iterations/README.md`、`.gitignore` 等文件（`git status` 可见
> 多个 `M`）。因此本文引用的行号以**撰写时刻**的文件为准；若后续这些文件被继续修改，
> 行号可能漂移，请以引用处的**原文片段**为准。下面第 1、4 条在撰写过程中已因并发编辑而失效，
> 已按最新内容更新。

## 附：已知的文档状态不一致（仅记录，未修改）

1. ~~`docs/iterations/README.md:103` 仍写 `RA-8 ... active`~~ —— **已在撰写期间被并发修复**：
   当前 `docs/iterations/README.md:103` 已写 `delivered`（2026-09-16 T3.6-B 闭合），
   与 `docs/ROADMAP.zh.md:2396` 的 `delivered` 一致。**此项已消除，无需 Lead 处理。**
2. `docs/resource-baseline.md:128` 的 "CI thresholds" 行仍写 `hosted Actions not run`，
   与事实不符：实测 CI 已跑过 17 次（§3.2）。该行需要更新。
3. `docs/evidence/it3-baseline-20260916/` 声称包含 per-case 文件与 server log（见
   `docs/resource-baseline.md:143-144`），但磁盘上不存在（§3.1）。
4. `docs/ROADMAP.zh.md:2430-2434` 的 "T3.6-A 证据……该增量只证明 native linux/arm64 构建"
   与 `:2396` 的 delivered 描述并存。两者并不矛盾（前者限定 T3.6-A 增量，后者是 T3.6-B
   闭合后的整体状态），但相邻出现容易误读，建议 Lead 加一句时态说明。
