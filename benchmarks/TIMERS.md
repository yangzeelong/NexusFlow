# 定时器粒度：为什么 Windows 上"睡 10 微秒"其实睡 2 毫秒

> 本文只留基准视角的结论与入口。**平台事实、实测数字与复现方式统一维护在
> [`../docs/platform/timer-differences.md`](../docs/platform/timer-differences.md)**，
> 这里不再复制一份，避免两处数字各自漂移。

## 结论

Win32 的睡眠单位是毫秒，`Sleep(1)` 按系统 tick 醒来；默认分辨率 15.625 ms，
`timeBeginPeriod(1)` 之后是 1 ms。所以任何正的亚毫秒 `sleep_for` 在 Windows 上都是
一次约 **1.9 ms** 的停泊——而池线程没有唤醒源，一停就是这一级流水线停一个 tick。

修复前 MSVC 线程池 `pool4 / pool0` 只有 68%，修复后 93.6%（L4cap16）；深链 +44%。

## 相关文档

- 平台事实（定时器表、绑核、SMT、观测工具）：[`../docs/platform/windows.md`](../docs/platform/windows.md)、
  [`../docs/platform/linux.md`](../docs/platform/linux.md)
- 逐窗口实测与复现：平台定时器对照文档见
  [`../docs/platform/timer-differences.md`](../docs/platform/timer-differences.md)
- 为什么线程池不用条件变量：[`../docs/design/thread-pool.md`](../docs/design/thread-pool.md)
- 线程池实验数据：[`PERFORMANCE.zh-CN.md`](PERFORMANCE.zh-CN.md) 第二部分 §14（线程池）
- 复盘长文（故事与教训）：
  [为什么 Windows 上"睡 10 微秒"其实睡 2 毫秒](https://github.com/yangzeelong/engineering-notes/blob/master/posts/2026-11-21-windows-timer-granularity.md)
