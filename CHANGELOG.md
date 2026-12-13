# Changelog

All notable changes to CoreProtect for Sunrise are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [3.8.0] - 2026-12-13

### Changed

- Build against `sunrise-plugin-sdk` 3.8.0 and advertise API version 3.8.

### Added

- `CoreProtectService::log_service`, a server-less logging funnel that applies the same blacklist
  lookup and pipeline push as the server-bus listeners, so level handlers can log without a
  `ServerContext`.
- `register_listeners` now takes the shared `Arc<CoreProtectService>` and derives the pipeline,
  inspector, config, channel and chunk handles from it.
