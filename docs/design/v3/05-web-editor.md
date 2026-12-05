# 05 - Web Editor

建设独立 Web 应用，用于可视化创建、编辑、校验和管理 Pipeline，并连接 Runtime Service。

## 已确认决策

Web Editor 采用独立 Web 应用，不嵌入 C++ Core 或 Runtime 进程。

## 核心能力建议

- Pipeline 画布：节点拖拽、连线、缩放和布局。
- Module 面板：从 Registry 获取可用节点。
- 属性面板：根据参数元数据动态生成配置表单。
- 校验反馈：展示 Schema 与语义校验错误。
- Pipeline 管理：保存、加载、复制和版本管理。
- Runtime 控制：启动、停止、查询状态。
- 运行观察：展示状态事件、日志和指标。

## 架构边界

- Editor 不自行维护 Module 元数据；通过 Runtime / Registry API 获取。
- Editor 编辑的是 Pipeline Draft。
- 运行控制通过 Runtime Service API 完成。
- 不通过 WebSocket 传输视频帧、Tensor 或大型数据 Payload。

## 待讨论

- 前端技术栈与图编辑组件。
- 草稿保存位置及多用户协作。
- Pipeline 版本与变更 diff。
- 权限模型与多 Runtime 连接管理。
