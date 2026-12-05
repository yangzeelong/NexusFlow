# 06 - Extensions 扩展体系

在不污染 Core 的前提下，为 GPU、AI 推理、视频处理和用户自定义能力提供可选扩展。

## 当前设计方向

第一阶段继续采用源码级可选扩展和独立 CMake 子项目，不引入动态插件加载。

## 建议扩展类别

- GPU：设备内存、异步执行及硬件相关能力。
- AI：模型推理与前后处理封装。
- Video：视频源、解码、图像处理和输出。
- Custom Modules：领域业务模块。
- Python Module：后续支持由 NexusFlow 执行 Python 自定义模块。

## Python 扩展边界

`extends/python` 与 `bindings/python` 分离。Python Module 需要单独处理 GIL、Message 转换、异常传播、生命周期和多 Worker 并发。

远程 Runtime 不应假设客户端 Python 对象可以直接传给服务端执行；应采用服务端安装扩展包或受控部署机制。

## 待讨论

- Extension ABI / API 稳定边界。
- 扩展依赖检测和构建选项。
- 扩展元数据如何注册到 Registry。
- Python Module 的隔离、安全与部署策略。
