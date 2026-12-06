# 04. CUDA Extension 边界、构建与安装

> 状态：Proposed — 待结合现有 CMake 实现确认。

## 1. 目标

CUDA 能力作为可选扩展接入。Core 默认构建、安装和消费不依赖 CUDA Toolkit、CUDA Runtime 或 TensorRT。只有显式启用 CUDA 扩展时，构建系统才查找 CUDA 工具链并创建 CUDA 目标。

## 2. 目录建议

```text
extensions/cuda/
  AGENTS.md
  README.md
  CMakeLists.txt
  include/nexusflow/cuda/
  src/
  tests/
  examples/
```

当前先建立 Agent 专属规程，不代表 CUDA 扩展实现已经开始。最终目录和 target 命名需与现有扩展约定确认。

## 3. 依赖边界

Core 允许通用 Buffer 描述、所有权抽象和不透明 Storage；禁止 include CUDA 头文件、暴露 CUDA Runtime 类型、默认 find_package(CUDAToolkit)、默认链接 cudart 或在默认 Core target 上附加 CUDA 编译选项。

CUDA Extension 负责 Toolkit 检测、CUDA 源文件编译、Runtime / Driver 依赖、allocation / copy / Stream / Event、CUDA 专属测试和安装导出。

TensorRT 不应成为基础 CUDA Buffer API 的必需依赖；只有独立推理适配层确有需要时再声明。

## 4. 构建模式矩阵

| 模式 | 预期结果 |
|---|---|
| 默认 Core，无 CUDA Toolkit | configure / build / test / install 成功 |
| 显式启用 CUDA，缺少 Toolkit | 配置阶段清晰报错 |
| 显式启用 CUDA，Toolkit 可用 | 构建 CUDA 扩展 |
| 只安装 Core package | 下游无需 CUDA Toolkit 即可 find_package / link Core |
| 下游显式链接 CUDA target | 需要对应 CUDA 运行时依赖 |
| CUDA 未启用 | 不安装 CUDA 头文件或 CUDA target |

必须通过独立 consumer project 验证导出 target，不只在仓库内部 build 成功。

## 5. CMake 设计检查点

开发前检查：
- 根 CMake 如何解析 NEXUSFLOW_EXTENSIONS。
- extensions/README.md 对扩展自包含的约定。
- Core target 的 PUBLIC / PRIVATE include、compile feature 和 link dependency。
- install(EXPORT)、NexusflowConfig.cmake 和 export namespace。
- 扩展 target 命名与 alias 约定。
- 扩展依赖是否通过 imported target 传递。
- 安装时扩展 target 是否进入独立 export set。
- 安装后的 Config 是否无条件 find_dependency(CUDAToolkit)。
- Windows / Linux 的 CUDA 编译器和 Toolkit 探测差异。

不得为让 CUDA target 安装成功而把 CUDA 依赖提升为 Core 公共依赖。

## 6. Target 命名（待确认）

候选内部目标 nexusflow_cuda；候选导出目标 Nexusflow::cuda 或 Nexusflow::nexusflow_cuda。应与现有 Nexusflow::nexusflow / Nexusflow::nexusflow_common 风格一致。未确认前，Issue 和示例不得依赖某个名称。

## 7. 安装与包消费

CPU-only consumer 应只 find_package(Nexusflow CONFIG REQUIRED) 并链接 Core target，不触发 CUDA Toolkit 查找。

CUDA consumer 显式链接 CUDA 扩展导出目标，并声明其 CUDA 编译语言 / Runtime 需求。确切 CMake 写法待 target 和 package 组织确认后补齐。

## 8. 平台范围（Open）

P0 明确第一版平台矩阵：Linux + GCC / Clang + NVIDIA CUDA Toolkit；Windows + MSVC + NVIDIA CUDA Toolkit；其他平台暂不承诺。不能在未测试平台写“支持”。CI 至少覆盖 CPU-only；CUDA GPU Runner 需单独确认。

## 9. 验收原则

- 默认 Core build 不查找 CUDA。
- 显式启用扩展才解析 CUDA 依赖。
- Core 公共头文件不包含 CUDA 类型。
- Core package 下游消费不需要 CUDA。
- CUDA package 依赖声明完整，不依赖仓库构建目录。
- 安装 / 导出 target 与文档一致。
- CPU-only 与 CUDA consumer 均有可复现验证。
