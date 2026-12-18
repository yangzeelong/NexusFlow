# 下一版开工单

> **状态**：2.0.0 发布准备中（发布候选阶段）。本版契约已全部落在 `CHANGELOG.md` 顶部的
> 版本节——该节目前仍写作 `[Unreleased]`，发版时整体改名为 `[2.0.0]`。`CMakeLists.txt` 的
> `project(Nexusflow VERSION 2.0.0)` 与默认 `NEXUSFLOW_RELEASE_VERSION` 以源码为准，最新 tag
> 是 `v2.0.0-preview.1`。
>
> **定位**：这一版还差什么、按什么顺序做。
> 长期路线图见 [`TODO.md`](TODO.md)；基准数字、测量协议与机器见
> [`benchmarks/README.md`](benchmarks/README.md)；构建/测试命令与硬规则见
> [`AGENTS.md`](AGENTS.md)。本文件不重复它们。
>
> **有效期**：只到本版发布为止。发版后**清空重填**，不要在旧内容上叠加。

---

## 1. 本版已落地

| 契约 | 内容 | 落点 |
| --- | --- | --- |
| 停止语义 | 单一同步、立即停止：删除 `Cancel()`、Graceful Stop/Drain、`Module::OnStop()`/`HasStopWork()`、`PipelineContext::RequestStop()` 与停止 token；快照用 `code`/`msg` 报告本轮结果 | `CHANGELOG.md` `[Unreleased]`、ADR-0012 |
| 消息 | 不再承担 Copy-on-Write：复制共享 Payload Holder，可变访问直接写共享 Payload，独立副本靠显式 `Clone()` | ADR 0009 |
| 单消息契约 | 一次 `Process()` 处理一条消息、至多一个逻辑输出；没有攒批与 `ProcessBatch` | ADR 0004 |
| 指标 | 合并为 `nexusflow::Metrics` 单类（计数器 + 样本），逐消息计时并入 `Module` 私有实现 | `CHANGELOG.md`、[`docs/design/telemetry.md`](docs/design/telemetry.md) |
| 模块运行时 | `ModuleRuntime` 拆成 facade + executor + 计数器/指标/选项协作者 | `src/module/`、`CHANGELOG.md` |

---

## 2. 未落地（按依赖排序）

| # | 工作项 | 现状 | 为什么排在这里 |
| --- | --- | --- | --- |
| 1 | 线程模型：默认策略、P/E 核摆放、join 模块入池评估 | 默认仍是每模块一线程；共享池与模块固定槽位亲和已实现，需显式 `PipelineContext::WithThreadPoolSize()` | 影响面最大，且会碰 `AGENTS.md` §5 的单写者前提与停机 join 顺序 |
| 2 | Join 分组缓存的外层 map 与峰值内存 | 双层哈希已消失（`RunJoin()` 现在是 `unordered_map<uint64_t, JoinGroup>` + 组内 `vector`），外层仍有每帧哈希/分配 | 收益小于 1，但改动局部 |
| 3 | 空闲等待的定时器地板 | `sleep_for(sourceIdleMs)`（默认 1 ms）、线程池退避 1 ms、`kParkTimeoutMs` 兜底 | 只影响低速率/空闲路径，可独立验收 |
| 4 | 错误上下文 `Result` | `ErrorCode` 已是 10 值 `enum class` 且有 `ToString()`，三处工厂已支持可选 `ErrorCode* outCode`，仍没有携带字符串上下文的 `Result` | 破坏性变更，走 major，必须排在最后 |

各条的目的、约束与验收口径写在 [`TODO.md`](TODO.md) §2，本文件不重复。

---

## 3. 待拍板（未确认的旧提议）

以下来自上一版开工单，**未实施**，是否仍要做需要重新确认后再动手：

1. **`Result` 接入方式**：源码内化 `yangzeelong/Containers`，还是 FetchContent 引入。
2. **边计数改名** `pushedTotal`/`poppedTotal` → `enqueuedTotal`/`dequeuedTotal`：纯重命名，
   要单独一个 PR，改完 `git grep` 必须为 0。
3. **模块输出命名** `moduleNameA_OUTPUT_moduleNameB`：影响 `queueNames` 拼装、`EdgeSnapshot::from/to`
   与若干断言，可读性问题而非正确性。

---

## 4. 发布前清单

具体步骤见 [`HARNESS.md`](HARNESS.md) §6.5，这里只列不可省的检查：

- `python3 tools/check_release.py` 与 `python3 tools/check_docs.py` 都返回 0。
- `CHANGELOG.md` 的 `[Unreleased]` 已清空并移入版本节；`docs/releases/<version>.md`、
  版本号（`CMakeLists.txt` 的 `NEXUSFLOW_RELEASE_VERSION` 与构建生成的 `Version.hpp`）与 tag 三者一致。
- 构建退出码 0 + `nexusflow_tests` 全绿；用例数量以实际运行输出为准，不在文档里写死。
- 性能结论同机、同 commit、同参数；跨机器/跨 commit 的绝对值不写。

---

## 5. 旧开工单里已作废的部分

保留这一节只为解释"为什么删"，不要据此施工：

- **攒批 / `ProcessBatch` / batch 尺寸调优**：ADR 0004 已取代，框架不再攒批。
- **`src/module/ModuleActor.{hpp,cpp}`、`src/core/Worker.*` 的文件级改动清单**：这些文件已不存在。
- **`build/perf-probe` 探针**：仓库内已有 `pipeline_benchmark` 目标，不需要那份副本。
- **"`docs/` 不入库"**：`docs/` 已入库并受 `tools/check_docs.py` 校验。
- **1.0.0 时代的基准数字、分支清单与 remote 分支处置**：现值见 `benchmarks/PERFORMANCE*.md`；
  本地分支/worktree/stash 已在 2026-12-18 决定暂不处置（见 `TODO.md` §2.5）。
