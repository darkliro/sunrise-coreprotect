# sunrise-coreprotect

A first-party, [CoreProtect](https://github.com/PlayPro/CoreProtect) 22.4-parity block,
container and entity logger for [Sunrise](https://playsunrise.net/docs/modding) servers,
written in Rust against [`sunrise-plugin-sdk`](https://github.com/darkliro/sunrise-plugin-sdk)
v5.0.0.

The crate owns the whole engine: the SQLite schema and migrations, the bounded async write
pipeline, the moderator filter grammar, the rollback planner, the listener wiring and the `/co`
command surface. All game and world access goes through the SDK's `ServerContext`, so the
engine is testable without a running server.

## What it does

- **18/18 upstream SQLite tables** — the `co_*` schema mapped to `block_logs`, `container_logs`,
  `entity_logs`, `item_logs`, `message_logs`, `session_logs`, `username_log`, the interned
  `users` / `materials` / `worlds` / `entity_map` tables, the parity `art_map` / `sign` / `skull`
  tables and the `*_rolled_back` undo mirrors, all in WAL mode with forward migrations.
- **Bounded async pipeline** — the tick loop only enqueues; one worker batches and commits on a
  size or time trigger. A full queue drops and counts events instead of stalling the server, and
  queries are posted to the same worker.
- **15 `/co` commands** plus `network-debug` — inspect, lookup, rollback, restore, undo, preview
  apply/cancel, purge, near, status, reload, consumer control, teleport, page and help, with the
  CoreProtect aliases (`i`, `l`, `rb`, `rs`, `pg`, `tp`).
- **55/55 listener families wired in the plugin** — blocks, fluids, fire, explosions, pistons,
  containers, hoppers, signs, chat, commands, sessions, usernames, kills, spawns, drops,
  pickups, crafting, food, hanging entities, bone-meal growth, block formation, campfires, item
  breakage, arrow pickups, lectern books, chunk population and the `coreprotect:handshake`/`data`
  client channel. The plugin makes 52 subscriptions over 50 distinct SDK events; the engine emits
  48 of those event types, so 54 of the 55 family rows receive a real host event today.
  [`PARITY_LEDGER.toml`](PARITY_LEDGER.toml) tracks `status = "wired_plugin"` and a
  per-family `engine_emission` (54 emitted, 1 pending). `CraftItemEvent` is emitted for menu,
  crafting-table and shift-click takes; `InventoryClickEvent` is only partially emitted on the hub
  default route, so `InventoryClickListener` stays pending. Families that share an
  event are emitted through it: `EntityBlockFormListener` and `EntityInteractListener` both use
  `EntityChangeBlockEvent`, `BlockPreDispenseListener` uses `BlockDispenseEvent`, and
  `PlayerChatListener`/`PaperChatListener` both use `AsyncChatEvent`. The row set records
  `BlockGrowEvent` under `StructureGrowListener`; the SDK has no `StructureGrowEvent`, so tree
  and crop growth share `BlockGrowEvent`.
- **Pseudo-users** — `#tnt`, `#creeper`, `#lava`, `#water` and the other environment actors are
  logged and filterable as users.
- **Granular permissions** — real `coreprotect.*` permission nodes plus a `[coreprotect.permissions]`
  minimum-op-level fallback, including per-family `coreprotect.families.*` lookup grants.
- **`blacklist.txt`** — CoreProtect's user, command, material, entity and `material@user` entries,
  re-read by `/co reload`.
- **`/co purge <duration> #optimize`** — checkpoint the WAL, then `VACUUM` the file on demand.
- **Atomic rollback / restore / undo / preview** — chunk-grouped plans drained on a per-tick
  budget, with item NBT, entity persistent data and an undo mirror written in the same move.
- **Item and entity metadata** — container and dropped-item rows carry `item_nbt` (damage and
  custom data), entity rows carry persistent data, so a rollback restores the original stacks.

## sunrise-plugin-sdk integration

Built against [`sunrise-plugin-sdk`](https://github.com/darkliro/sunrise-plugin-sdk) v5.0.0.

| Item | Value |
|---|---|
| `Plugin` struct | `CoreProtectPlugin` |
| Manifest name | `sunrise-coreprotect` |
| Declared API version | `ApiVersion::new(5, 0)` |
| Registered service | `Arc<CoreProtectService>` (`ctx.register_service`) |
| `soft_depends` | `sunrise-worldedit` |
| Command | `/co` |
| Config | `<plugins>/sunrise-coreprotect/coreprotect.toml`, `[coreprotect]` section |
| Database | `coreprotect/coreprotect.db` by default |

The path dependency in `Cargo.toml` requires `sunrise-plugin-sdk ^5.0.0`; `Cargo.lock` pins 5.0.0,
and the plugin advertises API 5.0. The 5.0 cut is a flag day: a 5.0 host rejects 4.x plugins, so
this crate re-declares its API version rather than relying on a rolling upgrade.

On enable the plugin reads `[coreprotect]`, opens the SQLite store, loads `blacklist.txt`, starts
the pipeline worker, registers the service and `/co`, and subscribes every listener family. On
disable it stops the worker, unregisters the commands and listeners, and closes the store.

## Commands

Root command: `/co`. Console senders bypass the permission checks.

| Command | Aliases | Description |
|---|---|---|
| `/co help` | — | List the command surface. |
| `/co inspect [page:<n>]` | `/co i` | Toggle the click inspector; click a block to read its history, right-click a container. |
| `/co lookup <filters> [#count\|#summary]` | `/co l` | Search the logs. Without `r:` the search is global, matching CoreProtect 22.x. |
| `/co rollback <filters> [#preview]` | `/co rb` | Revert matching changes; `#preview` arms `/co apply`. |
| `/co restore <filters> [#preview]` | `/co rs` | Re-apply matching changes; `#preview` arms `/co apply`. |
| `/co undo` | — | Undo the last completed rollback or restore. |
| `/co apply` | — | Apply the caller's pending preview (five-minute lifetime). |
| `/co cancel` | — | Drop the caller's pending preview. |
| `/co purge <duration> [#optimize]` | `/co pg` | Delete rows older than the duration; `#optimize` checkpoints and `VACUUM`s. |
| `/co near [radius]` | — | List players within the radius. |
| `/co status` | — | Show engine, pipeline and database state. |
| `/co reload` | — | Re-read `[coreprotect]` and `blacklist.txt`. |
| `/co consumer <status\|pause\|resume\|flush>` | — | Inspect or control the log worker. |
| `/co teleport [world] <x> <y> <z>` | `/co tp` | Teleport to a location. |
| `/co page <n>` | — | Re-show a page of the last lookup. |
| `/co network-debug [on\|off]` | — | Show or toggle SQLite network debugging. |

Filters: `u:<user>`, `t:<duration>` (`30m`, `5d2h`, `1h-2h`), `r:<radius>`, `r:<n>x<h>`,
`r:#world`, `r:#global`, `c:<x>,<y>,<z>[,world]`, `a:<action>`, `b:<block>`, `e:<material>` and
`f:<text>`. `#count` and `#summary` change the lookup output; `#preview` changes a rollback or
restore into a preview.

`max_radius` is enforced on an explicit `r:` for lookup and on every rollback/restore;
`default_radius` applies to rollback/restore (and to `/co near`) but, by design, not to `/co
lookup`, which searches globally unless `r:` is given.

## Permissions

Permission nodes checked by the command and lookup layers:

- `coreprotect.help`, `coreprotect.inspect`, `coreprotect.lookup`, `coreprotect.near`
- `coreprotect.rollback`, `coreprotect.restore`, `coreprotect.purge`, `coreprotect.reload`
- `coreprotect.status`, `coreprotect.consumer`, `coreprotect.give`, `coreprotect.networking`
- `coreprotect.families.{block,chat,command,sign,click,container,inventory,item,kill,spawn,session,username}`

`/co` itself stays a gamemaster command, and `/co undo` requires both `rollback` and `restore`.
When a host does not implement the nodes, `[coreprotect.permissions]` supplies a minimum op level
per node and lookup family (`2`–`5`, or `"nobody"`); a family with no key inherits the resolved
`lookup` level, and `give` means nobody when unset, matching CoreProtect. A non-operator only
reaches a node the table names explicitly. `coreprotect.networking`, which gates the
`coreprotect:handshake` client-mod channel, goes through the same table and fallback: set
`networking = <level>` (or `"nobody"`) to control it without a host permission node.

## Configuration

`<world root>/coreprotect.toml`:

```toml
[coreprotect]
enabled = true
database = "coreprotect/coreprotect.db"
blacklist = "blacklist.txt"
batch_ms = 500
batch_events = 1000
queue_capacity = 16384
skip_generic_data = true
log_blocks_per_tick = 2048
rollback_blocks_per_tick = 5000
default_radius = 10
max_radius = 100
rollback_entities = true
lookup_rows = 5
command_ui = true
# auto_purge = "30d"

[coreprotect.storage]
disable_wal = false
checkpoint_seconds = 300
database_lock = true
duplicate_suppression = true
optimize_on_purge = false

[coreprotect.logging]
block_place = true
block_break = true
container_transactions = true
# ...one switch per event family
```

`[coreprotect.permissions]` holds the minimum levels, and `[coreprotect.worlds."<dimension id>"]`
overrides per-world budgets. A misspelled key is refused rather than silently ignored.

The old `suntps.toml` name and a legacy `suntps/coreprotect.db` are still read when the
`coreprotect` path is absent, so an upgrade keeps its existing configuration and history.

## Persistence and rollback

- Rows are written in WAL mode; every batch is one transaction and the worker checkpoints the log
  on a timer.
- A `database_lock` row refuses to open a file another live server holds, so two servers cannot
  write the same history.
- `/co rollback` and `/co restore` read every matching row in pages, group the plan by chunk and
  drain it on `rollback_blocks_per_tick`. Each applied row is mirrored into its `*_rolled_back`
  table, which is what `/co undo` replays.
- A `#preview` is per player, expires after five minutes, and is applied atomically by `/co apply`.
- Container and item rows restore `item_nbt`; entity rows restore persistent data. A failed row
  leaves the move pending so a repeated `/co undo` can finish it.

## Embedding

```rust
use sunrise_coreprotect::{CoreProtectConfig, CoreProtectService};

let service = CoreProtectService::open_in_memory(CoreProtectConfig::default())?;
// ... push events through the engine and flush the worker
service.flush()?;
```

Inside a server, register `CoreProtectPlugin::new()`, retrieve `CoreProtectService` from the
service registry, and share it with other plugins. The engine is standalone: SQLite arrives
through the bundled `rusqlite`, and no Bukkit, Paper or Folia type crosses its API.

## Building

Requires Rust 1.95 and edition 2024. The crate depends on a local `../sunrise-plugin-sdk`
checkout, so clone
[`sunrise-plugin-sdk`](https://github.com/darkliro/sunrise-plugin-sdk) next to this repository
before building.

```sh
cargo build --locked
```

## Testing

```sh
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
cargo fmt --check
```

The suite covers the schema and migrations, the async pipeline and drop accounting, the filter
grammar and generated SQL, rollback planning and the undo mirror, the interning tables, the
listener families, permissions and blacklist parsing, and the SDK enable/disable lifecycle
through the real `PluginManager` and `LiveServerHost`.

## License

[PolyForm Shield License 1.0.0](https://polyformproject.org/licenses/shield/1.0.0/), as declared
in `Cargo.toml`. This is a source-available license, not an OSI open-source license.

## Attribution

`sunrise-coreprotect` is an independent implementation of CoreProtect's logging, inspection and
rollback behaviour for the Sunrise plugin SDK. The parity target is
[CoreProtect 22.4 by PlayPro / IntelliDev](https://github.com/PlayPro/CoreProtect); CoreProtect is
not bundled, and no upstream code is included here. Command names, filter syntax and the
`co_*` schema are modelled after CoreProtect so existing moderators and documentation still
apply.
