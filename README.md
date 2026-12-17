# sunrise-coreprotect

**CoreProtect-class block, container and entity logging and rollback for Sunrise — written in Rust,
built for Java/Paper admins tired of tick freezes and for Rust developers who want a clean SDK 8
plugin.**

`sunrise-coreprotect` is a first-party, independent Rust clean-room implementation compatible
with [CoreProtect](https://github.com/PlayPro/CoreProtect)'s command syntax and `co_*` schema,
with zero upstream code. It owns the SQLite schema, the bounded async write pipeline, the
moderator filter grammar, the rollback planner, the listener wiring and the `/co` command
surface. Every game and world access goes through the SDK `ServerContext`, so the engine is
testable without a running server.

## Why not just use a Paper/Spigot plugin?

Paper and Spigot leave you with a main-thread Java logger and a synchronous-feeling rollback
loop. `sunrise-coreprotect` is built around host capabilities that a stock Bukkit server does not
give you:

| What you get | Why it matters |
|---|---|
| **Zero-GC Rust SQLite logging** | The tick loop only enqueues events into a bounded queue; one Rust worker batches writes into WAL SQLite transactions. A full queue drops and counts events instead of stalling the server. |
| **Chunked `BatchHost` batches sized by `rollback_blocks_per_tick` (including per-world overrides)** | Rollbacks stage changes into host-managed chunk batches and flush atomically against the live world. Any host batch veto or open/stage/flush error aborts the failing batch with zero writes in that batch and propagates the error (never silently falling back to direct writes); hosts without `BatchHost` fall back to direct world writes. Batches are owner-scoped and revoked in `on_disable`. |
| **`EffectHost` bounded feedback** | Inspector and rollback acknowledgements emit particles and sounds through the host's per-plugin `PacketBudget`, so feedback stays bounded and can never flood clients. `on_disable` drops the `EffectOwner` and the SDK manager cleans up pending effects. Hosts without `EffectHost` still get full command feedback. |
| **`WorldUuid` multi-world safety** | Worlds are identified by UUID as well as id, so a renamed or reloaded world cannot redirect a rollback into the wrong dimension: a rollback whose world's resolved `WorldUuid` no longer matches the UUID recorded for it is rejected with a clear error. Multi-world rollbacks stay isolated per world. |
| **`on_disable` zero-leak reload** | Disable stops the worker, unregisters every service, command and listener, revokes owned batches, drops the `EffectOwner` (the SDK manager cleans up pending effects), and releases owned generations and world mappings. Re-enabling starts a fresh generation with zero leaked state. |
| **2-second local testing + `.smod` readiness** | Boot the real `PluginManager` and scripted actions in-process with `sunrise-plugin sim`, then package the bridge-ready native `.smod` with `sunrise-plugin pack`. |

## Quick start

```sh
cargo test --locked
sunrise-plugin sim . --actions "tick 5"
sunrise-plugin pack . sunrise-coreprotect.smod
```

`sunrise-plugin` comes from the
[`sunrise-sdk-bridge`](https://github.com/darkliro/sunrise-sdk-bridge) CLI; `sim` runs the plugin
in a temporary in-process harness, and `pack` produces the `.smod` consumed by the Sunrise SDK
bridge. `sunrise-plugin check .` validates the crate before packing.

## What it does

- **18/18 CoreProtect-compatible SQLite tables** — the `co_*` schema mapped to `block_logs`, `container_logs`,
  `entity_logs`, `item_logs`, `message_logs`, `session_logs`, `username_log`, the interned
  `users` / `materials` / `worlds` / `entity_map` tables, the compatible `art_map` / `sign` /
  `skull` tables and the `*_rolled_back` undo mirrors, all in WAL mode with forward migrations.
- **Bounded async pipeline** — tick handlers only enqueue; one worker commits batches on a size
  or time trigger. Queries go through the same worker, and drop/overflow counters are exposed
  through `/co status` and `/co consumer`.
- **16 `/co` commands** plus `network-debug` — inspect, lookup, rollback, restore, undo, preview
  apply/cancel, purge, near, status, reload, consumer control, teleport, page, help and Java
  CoreProtect import, with the CoreProtect aliases (`i`, `l`, `rb`, `rs`, `pg`, `tp`).
- **55/55 listener families wired** — blocks, fluids, fire, explosions, pistons, containers,
  hoppers, signs, chat, commands, sessions, usernames, kills, spawns, drops, pickups, crafting,
  food, hanging entities, bone-meal growth, block formation, campfires, item breakage, arrow
  pickups, lectern books, chunk population and the `coreprotect:handshake`/`data` client channel.
  Container logging records the slot index and item NBT, and open-container diffs flush on
  player disconnect as well as close.
  [`PARITY_LEDGER.toml`](PARITY_LEDGER.toml) tracks `status = "wired_plugin"` and per-family
  engine emission (54 emitted, 1 pending).
- **Pseudo-users, permissions and blacklist** — environment actors (`#tnt`, `#creeper`, `#lava`,
  `#water`, ...) are logged and filterable; real `coreprotect.*` permission nodes plus a
  `[coreprotect.permissions]` minimum-op-level fallback; CoreProtect `blacklist.txt` entries are
  re-read by `/co reload`.
- **Deferred multi-tick rollback / restore / undo / preview** — chunk-grouped plans drain on
  `rollback_blocks_per_tick`; a plan larger than one tick's budget runs as a deferred multi-tick
  job with progress across server ticks and `/co cancel` to stop it. Item NBT, container slots,
  entity persistent data and an undo mirror are written in the same move. A failed write leaves
  the move pending so `/co undo` can finish it.
- **Production persistence and migration** — persistent `WorldUuid` in SQLite for every rollback
  type, an `auto_purge` retention scheduler, unbounded SQL pagination for large plans and
  `/co import <database.db>` to migrate a Java CoreProtect database.

## Commands

Root command: `/co`. Console senders bypass permission checks.

| Command | Aliases | Description |
|---|---|---|
| `/co help` | — | List the command surface. |
| `/co inspect [page:<n>]` | `/co i` | Toggle the click inspector; click a block to read its history, right-click a container. |
| `/co lookup <filters> [#count\|#summary]` | `/co l` | Search the logs. Without `r:` the search is global, matching CoreProtect. |
| `/co rollback <filters> [#preview]` | `/co rb` | Revert matching changes; `#preview` arms `/co apply`. |
| `/co restore <filters> [#preview]` | `/co rs` | Re-apply matching changes; `#preview` arms `/co apply`. |
| `/co undo` | — | Undo the caller's own newest completed rollback or restore. |
| `/co apply` | — | Apply the caller's pending preview (five-minute lifetime). |
| `/co cancel` | — | Drop the caller's pending preview or stop their active multi-tick rollback job. |
| `/co purge <duration> [#optimize]` | `/co pg` | Delete rows older than the duration; `#optimize` checkpoints and `VACUUM`s. |
| `/co import <database.db>` | — | Import worlds, users, materials, blocks and containers from a Java CoreProtect SQLite database. |
| `/co near [radius]` | — | List players within the radius. |
| `/co status` | — | Show engine, pipeline and database state. |
| `/co reload` | — | Re-read `[coreprotect]` and `blacklist.txt`. |
| `/co consumer <status\|pause\|resume\|flush>` | — | Inspect or control the log worker. |
| `/co teleport [world] <x> <y> <z>` | `/co tp` | Teleport to a location. |
| `/co page <n>` | — | Re-show a page of the last lookup. |
| `/co network-debug [on\|off]` | — | Show or toggle SQLite network debugging. |

Filters: `u:<user>`, `t:<duration>` (`30m`, `5d2h`, `1h-2h`), `r:<radius>`, `r:<n>x<h>`,
`r:#world`, `r:#global`, `c:<x>,<y>,<z>[,world]`, `a:<action>`, `b:<block>`, `e:<material>` and
`f:<text>`. `#count` and `#summary` change lookup output; `#preview` changes a rollback or
restore into a preview. `max_radius` is enforced on an explicit `r:` for lookup and on every
rollback/restore; `default_radius` applies to rollback/restore (and `/co near`) but, by design,
not to `/co lookup`, which searches globally unless `r:` is given.

## Permissions

- `coreprotect.help`, `coreprotect.inspect`, `coreprotect.lookup`, `coreprotect.near`
- `coreprotect.rollback`, `coreprotect.restore`, `coreprotect.purge`, `coreprotect.reload`
- `coreprotect.status`, `coreprotect.consumer`, `coreprotect.give`, `coreprotect.networking`
- `coreprotect.families.{block,chat,command,sign,click,container,inventory,item,kill,spawn,session,username}`

`/co` stays a gamemaster command. `/co undo` and `/co apply` are caller-scoped: they act only on
the caller's own newest move or pending preview, and check the node for that move's direction
(`coreprotect.rollback` for a rollback preview, `coreprotect.restore` for a restore preview)
instead of requiring both nodes. When a host does not implement the nodes,
`[coreprotect.permissions]` supplies a minimum op level per node and lookup family (`2`–`5`, or
`"nobody"`); a family with no key inherits the resolved `lookup` level, and `give` means nobody
when unset, matching CoreProtect. A non-operator only reaches a node the table names explicitly.

## Configuration

`<plugins>/sunrise-coreprotect/coreprotect.toml`:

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
# auto_purge = "30d"   # retention scheduler: purge rows older than this on startup and periodically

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
overrides per-world budgets. A misspelled key is refused rather than silently ignored. The old
`suntps.toml` name and a legacy `suntps/coreprotect.db` are still read when the `coreprotect`
path is absent, so an upgrade keeps its existing configuration and history.

## Persistence and rollback

- Rows are written in WAL mode; every batch is one transaction and the worker checkpoints the log
  on a timer.
- A `database_lock` row refuses to open a file another live server holds, so two servers cannot
  write the same history.
- `/co rollback` and `/co restore` read every matching row through unbounded SQL pagination (no
  row cap), group the plan by chunk and drain it on `rollback_blocks_per_tick`, or on the matching
  `[coreprotect.worlds."<dimension id>"]` override when configured. Plans larger than the
  per-tick budget run as deferred multi-tick jobs: progress is applied across server ticks and
  tracked in `rollback_jobs`, and `/co cancel` stops the caller's active job cleanly. On hosts
  with `BatchHost`, each batch is staged and flushed through the host batch seam; a host veto or
  open/stage/flush error aborts the failing batch with zero writes in that batch and propagates
  the error (never silently falling back to direct writes).
- `WorldUuid` is persisted in the SQLite `worlds` table and verified across every rollback type
  (blocks, containers, entities and items) before any write. A rollback into a world whose
  resolved `WorldUuid` no longer matches the recorded UUID is rejected with a clear error and
  zero writes. Otherwise the same plan writes through `ServerContext::with_world`. Each applied
  row is mirrored into its `*_rolled_back` table, which is what `/co undo` replays.
- `/co undo` and `/co apply` are per caller: `/co undo` reverts only the caller's own newest
  rollback or restore, and a `#preview` is per player, expires after five minutes, and is applied
  by that caller's `/co apply` (requiring only the permission node matching the preview direction).
- Container rows record the slot index and `item_nbt`; container and item rows restore
  `item_nbt`; entity rows restore persistent data. Open-container diffs flush on player
  disconnect. A failed row leaves the move pending so a repeated `/co undo` can finish it.
- When `auto_purge` is set, a retention scheduler purges rows older than the configured duration
  on startup and periodically while the plugin is enabled.

## Migrating from Java CoreProtect

Stop the Java server (or copy its database) and run `/co import <database.db>` from the Sunrise
console or an operator, for example:

```text
/co import plugins/CoreProtect/coreprotect.db
```

The importer reads the Java `co_world`, `co_user`, `co_material_map`, `co_block` and optional
`co_container` tables and copies worlds, users, materials, blocks and containers into the active
Sunrise store in one transaction. The Java source is opened read-only; keep a backup of both
databases before migrating, because imported rows are added to the current history. Imported
blocks and containers are immediately visible to `/co lookup`, rollback and restore commands.

## sunrise-plugin-sdk integration

Built against [`sunrise-plugin-sdk`](https://github.com/darkliro/sunrise-plugin-sdk) 8.1.2.

| Item | Value |
|---|---|
| `Plugin` struct | `CoreProtectPlugin` |
| Manifest name | `sunrise-coreprotect` |
| Declared API version | `ApiVersion::new(8, 0)` |
| Registered service | `Arc<CoreProtectService>` (`ctx.register_service`) |
| `soft_depends` | `sunrise-worldedit` |
| Command | `/co` |
| Config | `<plugins>/sunrise-coreprotect/coreprotect.toml`, `[coreprotect]` section |
| Database | `coreprotect/coreprotect.db` by default |

The tagged git dependency in `Cargo.toml` pins `sunrise-plugin-sdk` `v8.1.2`. On enable the plugin
reads `[coreprotect]`, opens the SQLite store, loads `blacklist.txt`, starts the pipeline worker,
registers the service and `/co`, and subscribes every listener family. On disable it stops the
worker, unregisters the commands and listeners, revokes owned batches, drops the `EffectOwner`
(the SDK manager cleans up pending effects), clears world mappings and closes the store. The
SDK manager's teardown revokes every plugin-owned generation, so `/co reload` and dev
disable/re-enable leave no stale owners, world mappings or tasks behind.

## Embedding and testing

```rust
use sunrise_coreprotect::{CoreProtectConfig, CoreProtectService};

let service = CoreProtectService::open_in_memory(CoreProtectConfig::default())?;
// ... push events through the engine and flush the worker
service.flush()?;
```

Inside a server, register `CoreProtectPlugin::new()`, retrieve `CoreProtectService` from the
service registry, and share it with other plugins. SQLite arrives through the bundled `rusqlite`,
and no Bukkit, Paper or Folia type crosses its API.

Requires Rust 1.95 and edition 2024. The crate builds standalone from the tagged
[`sunrise-plugin-sdk`](https://github.com/darkliro/sunrise-plugin-sdk) `v8.1.2` git dependency.

```sh
cargo build --locked
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
cargo fmt --check
```

The suite covers schema and migrations, the async pipeline and drop accounting, the filter
grammar and generated SQL, rollback planning and the undo mirror, interning tables, listener
families, permissions and blacklist parsing, Java CoreProtect database import, deferred
multi-tick rollback and cancellation, caller-scoped undo and apply permissions, and the SDK
enable/disable lifecycle through the real `PluginManager` and `LiveServerHost` — including
capability-present and capability-absent hosts for `BatchHost`, `EffectHost` and persistent
multi-world `WorldUuid` rollback checks.

## Stress Harnesses & Benchmarks

Five reproducible `--release` stress harnesses live under `examples/` to validate aged-database
query plans, sustained ingestion + WAL reclamation, concurrent mixed operations, `SIGKILL` crash
recovery, and 20 TPS tick-loop MSPT budgets:

```sh
cargo run --release --example harness_1_aged_cold
cargo run --release --example harness_2_saturation_wal
cargo run --release --example harness_3_allinone_ops
cargo run --release --example harness_4_crash_sigkill
cargo run --release --example harness_5_tickloop_20tps
```

Measured `--release` results (SQLite schema v4, 6 composite indexes, 64 MiB `journal_size_limit`,
async off-tick rollback planning, dedicated `rollback_store` connection, 8 ms per-tick block
budget):

| Harness | Workload | Key `--release` Metrics | Hard Assertions |
|---|---|---|---|
| `harness_1_aged_cold` | 5M mixed rows (645 MB on disk, 3 worlds, 1k players, 60d) | `page p50=0.145 ms / p99=9.849 ms`, `count p50=69.2 ms / p99=305.0 ms`, `VmHWM=7.48 MiB` | 36/36 oracle matches, `EXPLAIN QUERY PLAN` index usage, `quick_check=ok` |
| `harness_2_saturation_wal` | 5k→50k/s drain ramp (`flush()` included) + 1s reader + 100k purge + 20k writes | **`49,779 events/s`** sustained, `wal_max=66.6 MB → 0` after `TRUNCATE` | `dropped=0`, `written=20,000`, `lock_busy_errors=0`, `integrity_check=ok` |
| `harness_3_allinone_ops` | Same 1M DB: 20k `EventBus` events + 3 staff threads + 100k purge + 5k rollback | `/co rollback` dispatch **`2.102 ms`**, steady apply **`p50=3.152 ms / p99=8.656 ms`** | `dispatch < 50 ms`, `p50 < 25 ms`, `p99 < 25 ms`, `0` drops/errors/orphans |
| `harness_4_crash_sigkill` | Child process `SIGKILL` mid-ingest/purge + automatic stale-PID lock takeover | `boot_recovery=4.156 ms`, `total_recovery=8.627 ms` | Automatic `database_lock` takeover, `stale_jobs_recovered=1/1`, `integrity_check=ok` |
| `harness_5_tickloop_20tps` | Real 20 TPS (50 ms cadence) loop: `EventBus` + small (200) & large (3k) rollbacks + 3 staff + 100k purge | **`mspt p50=0.055 ms / p95=3.561 ms / p99=14.235 ms / max=14.235 ms`** | `mspt_p99 < 50 ms`, `mspt_max < 50 ms`, `200/200` + `3000/3000` restored, `integrity_check=ok` |

*Note: Harnesses run against `PluginManager` + `LiveServerHost` / `MockWorld` on real disk storage
to validate plugin and SQLite behavior before live Folia server soak testing.*

## License

[PolyForm Shield License 1.0.0](https://polyformproject.org/licenses/shield/1.0.0/), as declared
in `Cargo.toml`. This is a source-available license, not an OSI open-source license.

## Attribution

`sunrise-coreprotect` is an independent Rust clean-room implementation compatible with
[CoreProtect](https://github.com/PlayPro/CoreProtect)'s command syntax and `co_*` schema for the
Sunrise plugin SDK; zero upstream Java code is included here. CoreProtect is not bundled. Command
names, filter syntax and the `co_*` schema follow CoreProtect conventions so existing moderators
and documentation still apply.
