# Release Notes 规范

本目录存放**面向使用者的发布说明**，每个版本一个文件：`<version>.md`
（如 `2.0.0-preview.1.md`）。仓库里三类记录的分工是固定的，不要互相替代：

| 记录 | 面向谁 | 职责 |
|---|---|---|
| [`CHANGELOG.md`](../../CHANGELOG.md) | 维护者 / 需要完整变更的人 | 完整变更记录，按版本逐条列出 Added/Changed/Fixed 等；是事实来源 |
| `docs/releases/<version>.md` | 使用者 | 该版本 GitHub Release 正文的草案与存档：只讲影响使用者的变化 |
| GitHub Release | 使用者 | 发布页展示的正文；内容应与本目录对应文件一致，不得与 tag 代码矛盾 |

Release Notes 不是 CHANGELOG 的复制品：CHANGELOG 求全，Release Notes 求可读、可行动。

版本标识：`CMakeLists.txt` 的 `NEXUSFLOW_RELEASE_VERSION` 是完整版本（含 `-preview.N`
这类预发布后缀）；`project(... VERSION)` 只能是数字基版本。git tag、CHANGELOG 标题与
本目录文件名都使用完整版本。

## 1. 统一结构

按下面的顺序组织；**没有对应变更的章节直接省略**，不要为了凑齐结构写空章节或编造内容。

### Highlights

本版本最重要的 3–5 条变化。写“对使用者意味着什么”，不写内部实现细节。

### Breaking Changes

明确列出不兼容的 API、配置项与行为变化。每条必须给出**旧 API/旧行为 → 新 API/新行为**，
并能指向 CHANGELOG 中对应的 `**breaking**` 条目。没有 breaking 的版本省略本节。

### New Features

新增的公开功能与 API。写清入口（头文件 / 配置键 / 构建选项）和默认行为。

### Performance

只写有**可追溯证据**的性能结论，并注明：

- 测试平台与编译器版本；
- 测试参数（拓扑、模块数、capacity、窗口长度、重复次数、中位数口径）；
- 数据来源（`benchmarks/README.md` 的测量协议、`benchmarks/PERFORMANCE*.md` 的具体章节）；
- 对比对象（哪个 commit / 哪个构建，不能跨机器比绝对值）。

未验证、只有单次跑数、或跨机器/跨 commit 的绝对值不写入本节。

### Bug Fixes

列出使用者能感知的问题修复。内部重构、纯测试调整不算 bug fix。

### Migration Guide

存在 Breaking Changes 的版本**必须**提供。逐条给出替换方式（旧代码片段 → 新代码片段，
或配置键替换），并说明兼容期（如果保留旧拼写）。

### Validation

说明发布候选提交经过哪些验证：构建平台与编译器、测试执行结果、基准验证范围。
**未在待发布 tag 上跑过的验证必须明确写“未验证”**，不得用“应该没问题”代替。

### Documentation

给出 README、CHANGELOG、Benchmark、设计文档等入口链接。

## 2. 写作规则

- 不直接复制整段 CHANGELOG；只提炼对使用者有意义的部分。
- 不把未验证的性能数字写进 Release；不把历史 Benchmark 数据当成当前版本的测量结果。
- 重要 API 变化必须同时写出旧 API 与新 API；只说“重构了 X”不算说明。
- Release Notes 与对应 tag 的代码必须一致；发布后发现不一致时，修订 Release Notes，
  不改写 tag 指向的代码历史。
- 已经发布的 Release 不覆盖、不重写；需要修正时在发布页追加更正说明，并把结论回写到
  本目录对应文件与 CHANGELOG（若属于记录遗漏）。
- 预发布版本使用 SemVer 后缀（如 `-preview.1`），发布页必须勾选
  **This is a pre-release**；预发布不覆盖正式版本的条目与 tag。
- 详细实现原理留在 `docs/design/`、ADR 与 benchmark 文档中，Release Notes 只留结论与入口。

## 3. 生成与审核流程

GitHub 的自动生成结果只是**草稿**，不能直接发布：

1. 在 GitHub “Draft a new release” 中选择目标 tag 与上一个 tag，点击 **Generate release notes**。
2. 自动结果按 [`.github/release.yml`](../../.github/release.yml) 的 label 分类；label 缺失的
   PR 会落入 Other Changes。
3. 把自动结果整理成本目录的 `<version>.md`，按第 1 节结构人工重写；自动生成的列表只能作为
   查漏清单。
4. 运行 `python3 tools/check_release.py` 与 `python3 tools/check_docs.py`。
5. 由维护者人工审核后，再把正文粘贴到 GitHub Release 并发布；预发布版本勾选
   **This is a pre-release**。Agent 不得自行创建 Release 或推送版本 tag
   （见 [`AGENTS.md` §9](../../AGENTS.md)）。

发布前的完整操作清单见 [`HARNESS.md` §6.5](../../HARNESS.md)。

## 4. Label 与分类的映射

`.github/release.yml` 依赖下列 label。仓库目前只有 GitHub 默认 label，以下自定义 label
需要由维护者创建后自动分类才会生效（`gh label create <name> --description "..."`）：

| 分类 | Label | 状态 |
|---|---|---|
| Breaking Changes | `breaking-change` | 待创建 |
| New Features | `enhancement` | 已存在；沿用它，不再创建 `feature` |
| Performance | `performance` | 待创建 |
| Bug Fixes | `bug` | 已存在 |
| Documentation | `documentation` | 已存在 |
| Maintenance | `maintenance` | 待创建 |
| Dependencies | `dependencies` | 待创建 |
| 排除 | `skip-changelog` | 待创建 |

不改动现有 label 的语义；新增 label 只用于发布分类。一个 PR 可以同时带多个有意义的
分类标签；破坏性 API / 行为变更必须带 `breaking-change`。

## 5. 一致性检查

`tools/check_release.py` 负责机械可验证的部分（只读文件与本地 git，不需要网络或 Token）：

- CMake 的 `NEXUSFLOW_RELEASE_VERSION`、CHANGELOG 最新版本、版本标题与日期格式；
- 每个 CHANGELOG 版本是否有正确的 compare/tag 链接；
- 本地存在的 `vX.Y.Z` tag 是否都能在 CHANGELOG 找到；
- 含 `**breaking**` 的版本是否有 `### Migration`；
- README 中引用的 `releases/tag/vX.Y.Z` 是否存在于 CHANGELOG；
- 最新版本是否已有 `docs/releases/<version>.md`（缺失为 warning）。

CHANGELOG 与 Release Notes 的语义是否充分仍由人工审查判断，不交给脚本。
