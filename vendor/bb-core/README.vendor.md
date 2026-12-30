# Vendored: bb-core (CLI parser + config)

- Project: yangzeelong/bb-core (formerly Containers)
- Upstream: https://github.com/yangzeelong/bb-core
- Branch: `main`
- Commit: `93fcbe6eccaf457ce96eb9cd083803a736506b71`
- License: MIT (see `LICENSE`)

## Why this commit

`main` now includes the built-in INI backend (PR #22,
`feat(config): add built-in INI implementation`), so the vendored copy follows
`main` instead of the earlier `feat/config-ini` tip. The only difference between
the two snapshots is `bbcore/config/detail/IniConfig.hpp`.

## Purpose

- Typed command-line parsing for `pipeline_benchmark`
  (`bbcore/cli/CommandParser.hpp`).
- Format-agnostic configuration parsing (`bbcore/config/`): JSON and YAML
  backends are opt-in via `BB_CONFIG_JSONCPP` / `BB_CONFIG_YAMLCPP`; the INI
  backend has no third-party dependency and is always available
  (`ConfigType::Ini`, registered as `"ini"`).

Header-only; exposed as the exported `Nexusflow::bb_core` INTERFACE target
(with the `BB::Core::cli` alias for benchmarks) by
`cmake/3rdparty/bb-core.cmake`.

## Included files

`include/bbcore/` (the whole header tree, because `CommandParser.hpp` and the
config headers pull in `bbcore/Config.hpp`, `bbcore/stdx/Any.hpp`,
`bbcore/stdx/Result.hpp` and friends), `LICENSE`, `README.md`.

Upstream tests, examples, benchmarks, CMake files and `.github/` are omitted;
the project is not added as a subdirectory.

## Local modifications

None. Namespace is `bbcore`, headers live under `include/bbcore/`.
