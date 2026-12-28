# Changelog

All notable changes to CoreProtect for Sunrise are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.2.0] - 2026-12-28

### Added

- SDK 8.2 `ActorProvenanceHost` attribution for block, container and entity actions: real players,
  registered fake players/machines and explicit `#unknown` remain distinct from `#environment`.
- Lossless `ItemStack.raw_components` preservation in container/item log rows and rollback
  restoration, plus unclamped `InventoryKind::Custom { size }` container support.
- Entity rollback restores opaque persistent data through `spawn_entity_with_data` and
  `Entity::persistent_data`.
- Admin-console `PanelDescriptor` builder summarizing recent audit/rollback activity and evidence.

### Changed

- Command usage strings follow the `<name:kind>` / `[name:kind]` convention.

## [3.8.0] - 2026-12-13

### Changed

- Build against `sunrise-plugin-sdk` 3.8.0 and advertise API version 3.8.

### Added

- `CoreProtectService::log_service`, a server-less logging funnel that applies the same blacklist
  lookup and pipeline push as the server-bus listeners, so level handlers can log without a
  `ServerContext`.
- `register_listeners` now takes the shared `Arc<CoreProtectService>` and derives the pipeline,
  inspector, config, channel and chunk handles from it.
