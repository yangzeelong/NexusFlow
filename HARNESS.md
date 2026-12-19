# HARNESS.md — 工程约束

本文件是仓库的**约束总表**：凡是“必须这样做”的流程、代码、测量、文档规则，都写在这里。
[`AGENTS.md`](AGENTS.md) 是给编码 agent 的操作手册（怎么建、怎么跑、代码结构），它引用本文件；
测量方法论的细节在 [`benchmarks/README.md` 的「测量协议」节](benchmarks/README.md#测量协议)。

一句话：**流程约束看这里，操作手册看 AGENTS，测量细节看 `benchmarks/README.md` 的「测量协议」一节。**

## 0. 目录速查

| 想看什么 | 去哪 |
|---|---|
| 怎么构建、怎么跑测试、代码结构 | [`AGENTS.md`](AGENTS.md) §2 / §3 |
| Example 清单与构建目标 | `examples/README.md` / `examples/CMakeLists.txt` |
| 测试数量 | 测试运行输出；CI 的 `EXPECTED_*` |
| 文档职责与变更检查 | 本文件 §4 |
| 测量协议（阶梯、重复次数、噪声、口径） | [`benchmarks/README.md` 的「测量协议」节](benchmarks/README.md#测量协议) |
| 性能数据 | `benchmarks/PERFORMANCE.md`（英文）与 `benchmarks/PERFORMANCE.zh-CN.md`（中文） |
| 平台事实（定时器、绑核、perf） | `docs/platform/` |
| 设计文档与决策 | `docs/design/`、`docs/adr/` |
| 复盘、长文、跨项目对比 | [engineering-notes](https://github.com/yangzeelong/engineering-notes) |

## 1. 角色与流程

1.1 **PR 只能由用户提交**：不自行 push 新分支、不自行开 PR、不自行合并 PR。只有用户明确说
「可以提交 / 开 PR / 合并」之后才做；「看着办」「你觉得呢」「搞一下」都不算授权。日常只做到
工作区改动——把 diff 与验证结果汇报清楚，等用户拍板。

1.2 **提交收敛**：一个 PR 只留一组逻辑提交（代码 / 基准文档 / 仓库文档三类），逐次试跑的碎片
不带进去。合并用 `git reset --soft <base>` 后按组重新 stage，或 `git rebase -i <base>`；
整理完 `git log master..HEAD` 应该一眼读完。验证完的临时实验分支直接删。

重排/fixup 之后必须核对内容没变：`git diff <整理前的 head> HEAD` 为空。冲突解决按「该提交
当时的语义」取舍，不要用最终版覆盖中间提交——否则中间提交编译不过，`git bisect` 也失去意义。

1.3 **PR 必须能自解释**：模板见 [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md)。
有架构调整就必须给「之前 / 之后 / 代价」对比表；有新增函数就逐个写清「做什么 / 为什么引入 /
边界」。缺这两样的 PR 不算 ready。会活过这个 PR 的决策另写 ADR。

1.4 **验证四步**：构建退出码 0 → `nexusflow_tests` 全绿 → 性能类改动再跑基准 smoke → CI 绿
再喊 review。

1.5 **汇报**：数字 + 命令原文；跑了就说跑了，没跑就说没跑，拿不准标“未确认”。

每条结论都要绑定对象：是**已提交的 commit**，还是**未提交的工作区**。两者的结论不一致时
分开写（例如“head `abc1234` 有问题，工作区已修但未提交”），不能合并成一句“已解决”。

1.6 **review 反馈的处理**（顺序固定）：

1. 逐条复现，按 `真问题 / 已经修复 / 误报` 分类；分类前先看被 review 的那个 commit，
   不要拿工作区代码替它辩护。
2. 只做最小修复；不顺手重构、不扩大改动面。
3. 每条真问题补一个**确定性**回归用例（不依赖 sleep 抢时序、不靠概率），并让它先失败后通过。
4. 修复用 `git commit --fixup=<目标提交>` 压回对应逻辑提交，不留 “fix review findings” 这种
   孤立提交；rebase 后按 1.2 核对树一致。
5. 汇报逐条给结论 + 证据（用例名、命令、数字），误报也要写清为什么是误报。

1.7 **分支模型**：采用 GitHub Flow，长期分支只有 `master`；所有改动走短分支 + PR，发布用
tag 标识。完整规则（命名、生命周期、发布与维护分支）见 §6。

## 2. 代码约束

2.1 **计数单写者**：每个模块的 processed / dropped / join-expired / failed 只能有一个写线程
（依据与实现见 `AGENTS.md` §5）。任何并行化方案都必须让模块固定在一条线程上。

2.2 **新机制默认关闭**：默认行为等于上一个版本——`threadPoolSize = 0`、`queueFullPolicy = kBlock`。

2.3 **不新增逐条日志**：丢弃、超时这类高频事件只计数，不打日志（历史上每次丢弃一行 WRN，
1 秒百万行，直接把吞吐打塌）。

2.4 **C++14**：不用 C++17+ 语法；需要 optional 用 `include/nexusflow/common/Optional.hpp`。

2.5 **构建目录固定 `build`**：不新建 `build-release` 之类的名字。

2.6 **公开接口变更同步 `CHANGELOG.md`**；公开头文件里的枚举带 `k` 前缀（`PushResult`、
`QueueFullPolicy`）。

2.7 **先复现再修**：没有决定性复现（一条用例，或一个最小程序）的缺陷不改；“看起来像”
的判断在汇报里标“未确认”。修完再跑一次同一个复现，证明它从失败变通过。

## 3. 测量约束

3.1 方法细节见 [`benchmarks/README.md` 的「测量协议」节](benchmarks/README.md#测量协议)：一条阶梯、每档重复
不少于 3 次、报 `median [min .. max]` 与噪声范围、数字带机器名与 commit。

3.2 **不跨机器、跨 commit 比绝对值**；只比同一台机器上的前后。

3.3 没有前后数字的“性能优化”不算完成。

## 4. 文档约束

### 4.1 唯一事实源（Single Source of Truth）

| 信息类型 | 权威来源 |
|---|---|
| Example 清单与用途 | `examples/README.md` |
| Example 构建目标 | `examples/CMakeLists.txt` |
| 测试实现与实际数量 | `tests/` 源码与测试运行输出（CI 的 `EXPECTED_TEST_COUNT`/`EXPECTED_SUITE_COUNT`） |
| 公开 API | `include/nexusflow/` |
| 构建选项与默认值 | 根 `CMakeLists.txt` 与 `cmake/` |
| 配置行为 | 配置实现与对应测试 |
| 版本号 | `CMakeLists.txt` 的 `NEXUSFLOW_RELEASE_VERSION`（完整版本，含预发布后缀）；`project(... VERSION)` 只放数字基版本；编译期/运行时见 `include/nexusflow/Version.hpp` |
| 完整变更记录 | `CHANGELOG.md` |
| 发布说明（面向使用者） | `docs/releases/<version>.md`；GitHub Release 正文 |
| Benchmark 方法与结果 | `benchmarks/README.md` 与 `benchmarks/PERFORMANCE*.md` |
| 架构设计决策 | `docs/adr/` |
| 开发流程与 Agent 约束 | 本文件；操作入口见 [`AGENTS.md`](AGENTS.md) |

其他文档可以解释、总结或链接权威来源，但不要重复维护会变的事实。判断标准：
这个数字或清单下次代码变更时是否需要手动同步？需要，就放到权威来源，其他地方
只留指针。

### 4.2 Change Impact Matrix

| 变更类型 | 必须检查 |
|---|---|
| 新增/删除 Example | `examples/README.md`、`examples/CMakeLists.txt` |
| 公开 API 变更 | `CHANGELOG.md`、相关 API 文档、受影响的 Example |
| `Message`/`MessageMeta` 语义变更 | 相关设计文档、测试、Example、`CHANGELOG.md` |
| CMake 构建行为变更 | 构建说明（`README.md`、`AGENTS.md` §2）、CI 配置 |
| 配置项及默认值变更 | 配置文档、配置测试、示例配置 |
| Benchmark 变更 | `benchmarks/README.md`、测量方法与结果记录 |
| 目录结构或模块职责变更 | 对应目录 README；必要时更新 `AGENTS.md` |
| 架构决策变更 | 新增或更新 `docs/adr/`，并检查受影响的实现与文档 |

`必须检查` 不等于 `必须修改`：检查后判断是否需要动文档，不为了满足清单制造无意义
改动。确认不影响文档时，在 PR 的 Documentation Consistency 里注明。

### 4.3 文档更新责任

每次涉及代码变更，按顺序完成：

1. 识别本次修改涉及的模块与公开行为。
2. 按 §4.2 的矩阵检查相关文档。
3. 更新必要的权威来源（§4.1）。
4. 检查是否存在重复维护或过期描述，发现就删掉重复项、保留指针。
5. 提交前检查最终 diff，确认文档改动与代码改动一致。

自动化检查（`tools/check_docs.py`）只验证确定性事实：示例目录与清单/构建目标、
必需文档是否存在、相对 Markdown 链接是否有效。CHANGELOG 与 ADR 的语义是否充分
仍由本节的变更影响审查判断，不交给脚本。

PR 汇报必须包含 **Documentation Consistency**：

- `Updated`：本次更新的文档。
- `Checked, no changes required`：检查过但不需要修改的文档。
- `Not applicable`：可选，与本次变更无关的文档。

### 4.4 文档存放与长期决策

`docs/` 按用途分目录：`platform/`（会随平台版本变的**事实**）、`design/`（与实现同源的
**设计**）、`guide/`（面向使用者的操作指南）、`releases/`（发布说明存档）、`adr/`（决策记录）、
`blog/`（本仓维护的两篇长文）。复盘、跨项目对比放 `engineering-notes`，本仓只维护链接。

会活过 PR 的决策写成 ADR，放 `docs/adr/`，一页纸：状态 / 背景 / 决定 /
后果 / 备选 / 什么时候该重看。

### 4.5 不重复、不悬空

**同一段事实不写两处**：流程约束在本文件，测量在 `benchmarks/README.md`「测量协议」，设计在 `docs/design/`；
其它地方只留指针。示例清单与构建目标按 §4.1 的权威来源维护，`AGENTS.md` 只放链接。

**不留悬空标注**：公开行为变更必须在同一个 PR 内更新 `CHANGELOG.md` 与受影响的 ADR；
用例数量由 CI 报告，不在文档里手工维护。落版时清掉 `[Unreleased]`、`目标 X.Y`、`未发版`
这类临时标注。README 里的命令行语义、产物路径属于“公开事实”，每次涉及就同步；用例数量、
示例数量不在 README 重复记录，改为指向 §4.1 的权威来源。

## 5. 禁止事项（速查）

- 不自行 push / 开 PR / 合并
- 不新增 per-drop、per-timeout 日志
- 不跨机器比绝对值
- 不在两处写同一段事实
- 不用 C++17 语法
- 不改没有复现的缺陷；不拿工作区代码替已提交的 head 辩护

## 6. Git 分支策略

### 6.1 分支模型

采用 GitHub Flow，只有 `master` 一条长期分支。

- `master` 是唯一长期开发分支。
- 功能、修复、性能、文档改动一律使用短分支。
- 不引入长期 `develop` 分支。
- 发布版本用 Git tag 标识，不用长期 release 分支。
- 仅当某个已发布旧版本确实需要持续维护时，才创建 `support/<major.minor>`。

### 6.2 分支命名

统一 `<type>/<short-description>`，小写、描述性、用连字符：

- `feat/*` 新功能
- `fix/*` 缺陷修复
- `perf/*` 性能优化
- `refactor/*` 内部重构
- `docs/*` 文档
- `test/*` 测试
- `build/*` 构建系统与 CI
- `experiment/*` 临时实验

### 6.3 生命周期

1. 常规开发分支从最新 `master` 切出。
2. 每个分支只做一件独立的事。
3. ready 后开 PR，目标 `master`。
4. 合并前跑通构建、测试与 CI。
5. 合并后删除远端与本地分支。
6. 不复用已合并的旧分支做无关改动。

### 6.4 分支维护

- 常规开发分支以天计，不以月计。
- 不把已完成的功能分支当历史存档。
- 历史由 PR 记录与 Git tag 保存。
- 含未合并提交的分支，在内容评审前不删除。
- 实验分支结束后必须删除，或明确转正为常规开发。

### 6.5 发布管理

约束（Agent 行为边界）见 [`AGENTS.md` §9](AGENTS.md)；Release Notes 的结构与写作规则见
[`docs/releases/README.md`](docs/releases/README.md)。本节只列操作顺序。

- 使用 annotated tag `v<major>.<minor>.<patch>`；预发布用
  `v<major>.<minor>.<patch>-<suffix>`（如 `v2.0.0-preview.1`），并在 GitHub Release
  勾选 **This is a pre-release**。
- tag 必须指向 `master` 上已验证的提交。
- 常规发布不创建 `release/*` 分支。
- 只有多个已发布版本需要各自修 bug 时，才使用维护分支。

发布流程：

1. **确认版本**：`CMakeLists.txt` 的 `NEXUSFLOW_RELEASE_VERSION` 与 `CHANGELOG.md`
   最新版本标题一致（`project(... VERSION)` 只校验数字基版本）；
   `CHANGELOG.md` 含该版本的完整条目、正确的 compare/tag 链接与日期；含 breaking 的版本
   必须有 `### Migration`。
2. **准备正文**：按 [`docs/releases/README.md`](docs/releases/README.md) 的结构写
   `docs/releases/<version>.md`。GitHub 的 “Generate release notes” 结果（按
   `.github/release.yml` 分类）只作为查漏输入，必须人工重写。
3. **发版前全仓文档与门面审计**（落版 PR 必须逐项核对，不依赖自动脚本兜底）：
   - **变更对账**：比对 `CHANGELOG.md` 与 `docs/releases/<version>.md`，确认本版所有重要修复、性能改动与 ADR 编号一致无漏记、无笔误，且 `docs/releases/<version>.md` 已移除「草稿 / Draft」标注并更新为最终验证基线。
   - **设计文档与基准同步**：核查 `docs/design/`、`docs/platform/` 与 `benchmarks/` 是否与最终代码一致（无漂移的硬编码行号、无已废除 API/旧章节号引用、无残留的临时版本标签）。
   - **门面与用户指南一致**：核查 `README.md` 顶部速览数据、最新 Release 入口与安装产物清单，确认 `README.md` 导航表承诺的每一篇 `docs/guide/` 正文均已覆盖对应 API。
   - **路线图与开工单清理**：清理 `TODO.md` 中已落地/已否决项，按 `NEXT-VERSION.md` 顶部约定在发版时清空重填。
4. **校验**：在发布候选提交上运行
   `python3 tools/check_release.py --strict`（0 error、0 warning）与 `python3 tools/check_docs.py`；
   再按 §1.4 完成构建、`nexusflow_tests`、CI 全绿与必要的基准验证。发布相关的未合并提交必须先合入 `master`。
5. **打 tag**：确认 tag 指向已验证的 `master` 提交后，由用户确认再创建 annotated tag
   `vX.Y.Z` 或预发布 `vX.Y.Z-<suffix>`。Agent 不得自行创建或推送 tag。
6. **发布**：由维护者人工审核 `docs/releases/<version>.md` 后，把正文发布为 GitHub Release；
   预发布必须勾选 **This is a pre-release**，不直接使用自动生成结果。
7. **发布后核对**：确认 tag 能在 `CHANGELOG.md` 找到、README 的 Release 入口解析到该版本、
   `docs/releases/<version>.md` 与发布页正文一致；并同步检查 GitHub 仓库的 About 描述与 Topics 是否仍停留在旧版本数字或定位；若发布页有更正，同步回写存档。

### 6.6 PR 合并策略

策略本身（默认 Create a merge commit、Squash 的适用条件、不得改写已推送历史）见
[`AGENTS.md` §7](AGENTS.md)。本节只列合并前要做的检查：

1. 看 PR 的完整提交列表与 diff，不要只看描述。
2. 逐条确认提交是否有独立语义，以便判断 Squash 是否会丢失提交级历史或作者归属。
3. 确认 Release PR 的集成边界与 release commit 是否独立、是否位于最后。
4. 无法判断是否应 Squash、或需要 Rebase/Force Push 时，说明候选提交与理由，由用户决定，
   不自行合并或改写。
5. 合并前确认构建、测试与 CI 通过；正式 tag 指向 master 上已验证的合并提交。

### 6.7 Message 数据与元数据检查

原则见 [`AGENTS.md` §8](AGENTS.md)。涉及 `Message`/`MessageMeta` 或业务数据的改动，提交前检查：

1. `MessageMeta` 只放框架通用元数据；业务属性（时间戳、帧号等）必须放在 payload 的自定义结构里。
2. 自定义业务数据经 `Message` 的 Copy、Clone、Forward、广播后，内容与业务字段保持不变。
3. 不引入框架强制或默认生成的业务时间戳；`Message` 构造不读取时钟。
4. 新增 Example 必须覆盖真实的数据创建、DAG 传递和下游读取，而不只展示 API 调用。
5. 删除元数据字段或改变默认语义时，同步更新测试、文档与 CHANGELOG，并给出原因。
