# Plan d'émission des événements SDK par le moteur

## Base retenue

- **Base d'implémentation : `sunrise-test-pentest`, branche `playtest/plugins` (b2030b5).**
  C'est le seul checkout qui dépend de `sunrise-plugin-sdk` et qui possède un hôte réel
  (`crates/sunrise-gameplay/src/game/plugin_host.rs`) branché sur le moteur. Il contient
  déjà `BlockBreakEvent`, `PlayerJoinEvent` et `PlayerInteractEvent`.
- `sunrise-main` ne dépend pas de `sunrise-plugin-sdk` : y émettre des événements
  obligerait à introduire la dépendance et l'hôte live, hors périmètre.
- `sunrise-test-w5` / `w6` sont des ancêtres de `playtest/plugins` ; cette dernière est donc
  la base la plus complète. `sunrise-plugin-sdk` (`sdk/v3.7.0`, 69fced9) fournit les
  payloads v3.7.0 (dont `InventoryMoveItemEvent` avec holders source/destination).
- L'arbre `sunrise-main` local porte des modifications non commitées d'un autre travail :
  il n'a pas été touché.

## Inventaire des événements écoutés par coreprotect

Légende : ✅ déjà émis par le moteur, 🟡 émis par ce lot, ❌ non émis.

| Événement | Fichier listener | État | Point d'accroche moteur | Effort | Risque |
|---|---|---|---|---|---|
| BlockBreakEvent | blocks.rs | ✅ | `game/game_server.rs:break_block_as_player` | — | — |
| PlayerJoinEvent | player.rs | ✅ | `game/network/lan/mod.rs:lan_guest_joined` | — | — |
| PlayerInteractEvent | player.rs | ✅ | `packets_server.rs` / `interaction_server.rs` | — | — |
| BlockPlaceEvent | blocks.rs | 🟡 | `game/native_hooks/mod_server.rs:place_item_block` (avant `apply_placement`) | S | Moyen : le veto doit précéder toute écriture ; couvre aussi les plaquettes multi-blocs |
| BlockExplodeEvent | blocks.rs | 🟡 | `game/entities/explosion.rs:server_explode_as_source` (après `explosion_detonate`) | S | Moyen : `affected_blocks` réécrit la liste réelle ; annulation = pas de blocs mais dégâts entités conservés |
| SignChangeEvent | blocks.rs | 🟡 | `game/interface/sign_edit_server.rs:lan_sign_update` | S | Faible : émis après les hooks natifs, avant l'écriture ; lignes réécrites en texte brut |
| BlockBurnEvent | blocks.rs | ❌ | `gameplay-common/.../fire_behaviour.rs:block_burn_allowed` (couche commune, sans hôte plugin) | M | Élevé : nécessite de faire descendre l'hôte plugin dans `gameplay-common` ou un hook de niveau |
| BlockIgniteEvent | blocks.rs | ❌ | `native_hooks/base.rs:native_block_ignite` (couche commune) | M | Élevé : même problème de couche ; cause/entité à mapper |
| BlockGrowEvent | blocks.rs | ❌ | `native_block_grow_feature` / tick aléatoire (couche commune) | M | Élevé : couche commune |
| BlockSpreadEvent | blocks.rs | ❌ | `gameplay-common/.../blocks/level_access.rs:allow_spread` | M | Élevé : couche commune, chemin très chaud (chaque flux) |
| BlockFadeEvent | blocks.rs | ❌ | `level_access.rs:allow_block_fade` | M | Élevé : couche commune |
| BlockFormEvent | blocks.rs | ❌ | `level_access.rs:allow_block_form` | M | Élevé : couche commune |
| BlockFertilizeEvent | blocks.rs | ❌ | `game/items` (bone meal) / `native_hooks/bonemeal.rs` | M | Moyen : liste des blocs écrits à collecter sans allocation par tick |
| BlockPistonExtend/RetractEvent | blocks.rs | ❌ | `game/blocks` (piston) | M | Moyen : événements par bloc déplacé, volume élevé |
| BlockFromToEvent | blocks.rs | ❌ | `level_access.rs` (fluides) | M | Élevé : couche commune, très chaud |
| LeavesDecayEvent | blocks.rs | ❌ | tick aléatoire des feuilles | M | Moyen : couche commune |
| BlockDispenseEvent | blocks.rs | ❌ | `game/blocks/dispenser.rs` | M | Faible : point unique mais item/velocity à mapper |
| PlayerBucketEmpty/FillEvent | blocks.rs | ❌ | `game/items/buckets.rs` | S | Faible |
| PortalCreateEvent | blocks.rs | ❌ | `game/blocks/nether_portal.rs` | M | Moyen : raison et liste de blocs |
| CampfireStartEvent | blocks.rs | ❌ | `game/blocks/campfire.rs` | S | Faible |
| InventoryOpenEvent | containers.rs | ❌ | `game/network/lan_actions/menus.rs:open_block_menu` | M | Moyen : mapping menu → `InventoryKind` + holder |
| InventoryCloseEvent | containers.rs | ❌ | `menus.rs:guest_close_menus` / `guest_container_closed` | M | Moyen : plusieurs chemins de fermeture |
| InventoryClickEvent | containers.rs | ❌ | `packets_server.rs:lan_default_container_click` | L | Élevé : mapping `ClickType`/`InventoryAction`/section, annulation transactionnelle |
| InventoryMoveItemEvent | containers.rs | ❌ | `game/blocks/hopper*` / `block_entity_ticks` | M | Moyen : holders source/destination v3.7.0, chemin par tick |
| CraftItemEvent | containers.rs | ❌ | `game/items/crafting*` | M | Moyen : recette + résultat |
| PlayerArmorStandManipulateEvent | containers.rs | ❌ | `game/entities` (armor stand) | S | Faible |
| AsyncChatEvent | player.rs | 🟡 | `game/network/lan/mod.rs:ChatSubmitted` | S | Faible : réécriture en texte brut, viewers non renseignés |
| PlayerCommandPreprocessEvent | player.rs | 🟡 | `game/network/lan_actions/commands_server.rs:guest_command` | S | Faible : couvre les commandes signées et non signées |
| PlayerDropItemEvent | player.rs | 🟡 | `game/items/item_entities.rs:guest_drop_held` | S | Faible : annulation = renvoi d'inventaire ; le drop créatif passe par `player_drop` (non couvert) |
| PlayerItemBreakEvent | player.rs | 🟡 | `game/items/durability.rs` (`World::broken`) | S | Faible |
| PlayerPickupArrowEvent | player.rs | 🟡 | `game/network/lan_actions/pickups_server.rs:guest_arrows` | S | Faible : annulation ne rend pas la flèche au monde |
| EntityDeathEvent | entities.rs | 🟡 | `game/mobs/creatures/death_tail.rs:finish_mob_death` | S | Faible : joueurs couverts par `PlayerDeathEvent` (non émis) |
| PlayerDeathEvent | player.rs | ❌ | `game/network/lan_actions/respawn_server.rs` | M | Moyen : drops/exp/message |
| EntityDamageByEntity/BlockEvent | entities.rs | ❌ | `game/entities/general` (hurt) | M | Moyen : source de dégâts à mapper |
| EntityExplodeEvent | entities.rs | ❌ | `explosion.rs` (explosion d'entité) | S | Faible : réutilise `BlockExplodeEvent` |
| EntityChangeBlockEvent | entities.rs | ❌ | `native_hooks` (enderman, falling block) | M | Moyen |
| CreatureSpawnEvent | entities.rs | ❌ | `game/mobs` (spawn) | M | Moyen : appelé pour chaque mob |
| EntityPickupItemEvent | entities.rs | ❌ | `game/entities/pickups` | S | Faible |
| FoodLevelChangeEvent | entities.rs | ❌ | `game/items/consume` | S | Faible |
| ProjectileLaunchEvent | entities.rs | ❌ | `game/entities/projectiles` | S | Faible |
| HangingPlace/BreakEvent | entities.rs | ❌ | `game/entities/hanging` | M | Moyen |
| PlayerQuitEvent | player.rs / channel.rs | ❌ | `game/network/lan/mod.rs:HostEvent::Left` | S | Faible : deux chemins (participant / fake player) |
| PlayerInteractEntityEvent | player.rs | ❌ | `interaction_server.rs:guest_interact` | S | Faible |
| PlayerTakeLecternBookEvent | player.rs | ❌ | `game/interface/lectern*` | S | Faible |
| PluginMessageEvent | channel.rs | ❌ | `packets_server.rs` (`S::CustomPayload` non reconnu) | S | Faible : ajouter un bras générique |
| ChunkPopulateEvent | world.rs | ❌ | `game/world` (génération) | M | Moyen : couche génération |

## Blocages de conception identifiés

1. **Événements de la couche `sunrise-gameplay-common`** (burn, ignite, spread, fade, form,
   grow, fluid) : l'hôte plugin vit dans `sunrise-gameplay` et `ServerGame`. Les hooks natifs
   sont appelés depuis `gameplay-common` avec seulement `LevelAccess`. Il faut décider soit
   d'y descendre un trait d'observation, soit de remonter ces points dans `sunrise-gameplay`.
2. **InventoryClickEvent** : le moteur calcule un clic « décidé » (journal, transaction,
   prédiction client) sans structure équivalente à `InventoryAction`/`ClickType`. Le mapping
   et l'annulation sont une décision de conception, pas une simple émission.
3. **Événements par tick très chauds** (spread de fluides, hopper move) : toute émission doit
   être conditionnée à `listener_count_for::<E>() > 0` pour ne pas allouer sans abonné.

## Mécanique d'émission ajoutée

- `SunrisePluginHost::event_listeners::<E>()` : un lookup par événement, aucun travail si
  aucun plugin n'écoute.
- `ServerGame::plugin_dispatch` : emprunte l'hôte, contient les paniques (`with_plugin_host`),
  et retourne `false` sans abonné.
- `ServerContext::send_plugin_message` implémenté dans l'hôte live (paquet `CustomPayload`).
