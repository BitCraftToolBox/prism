//! Downstream relay client — connects to the Prism relay SpacetimeDB module
//! (standard SDK 2.x) and applies sink messages by calling its reducers.
//!
//! Uses latency-tiered batching: player upserts flush every ~100ms, enemies
//! every ~250ms, resources every ~1000ms.

use std::sync::Arc;

use anyhow::Result;
use log::info;
use tokio::sync::mpsc::Receiver;

use crate::config::Config;
use crate::shutdown::SharedShutdown;

pub mod batcher;
pub mod connection;

/// Default bounded-channel capacity from processor → relay.
pub fn relay_capacity(_config: &Config) -> usize {
    16384
}

#[derive(Debug, Clone)]
pub enum RelayMsg {
    ReplaceResources {
        region_id: u8,
        rows: Vec<ResourceRow>,
    },
    /// Snapshot-phase payload for growth timers in this region.
    /// This is insert-only (no table wipe) because resource replacement owns cleanup.
    ReplaceGrowthTimers {
        region_id: u8,
        rows: Vec<GrowthTimerRow>,
    },
    ReplaceEnemies {
        region_id: u8,
        rows: Vec<EnemyRow>,
    },
    /// Snapshot-phase payload for herds in this region (static spawners).
    ReplaceHerds {
        region_id: u8,
        rows: Vec<HerdRow>,
    },
    ReplacePlayers {
        region_id: u8,
        rows: Vec<PlayerRow>,
    },
    ReplacePlayerStates {
        region_id: u8,
        rows: Vec<PlayerStateRow>,
    },
    ReplaceCrafts {
        region_id: u8,
        recipe_rows: Vec<RecipeMetaRow>,
        rows: Vec<CraftUpdateRow>,
    },
    /// Snapshot-phase reconciliation: the full set of craft ids prism currently
    /// sees upstream for a region. Expires any craft the relay still has as
    /// `Active` for this region but that's missing from the set — covers
    /// deletes prism missed (disconnect, upstream maintenance, SpacetimeDB bugs).
    ReconcileCrafts {
        region_id: u8,
        craft_ids: Vec<u64>,
    },
    /// Snapshot-phase payload: full replacement of all claim tables for a region.
    ReplaceClaims {
        region_id: u8,
        meta_rows: Vec<ClaimMetaRow>,
        info_rows: Vec<ClaimInfoRow>,
        supply_rows: Vec<ClaimSupplyRow>,
    },
    /// Snapshot-phase payload: full replacement of `claim_member` for a region.
    ReplaceClaimMembers {
        region_id: u8,
        rows: Vec<ClaimMemberRow>,
    },

    /// Snapshot-phase payload: full replacement of `trade_order` for a region.
    /// Always sent, even when empty, so stale rows get wiped.
    ReplaceTradeOrders {
        region_id: u8,
        rows: Vec<TradeOrderRow>,
    },
    /// Snapshot-phase payload: full replacement of `shop_info` for a region.
    /// Always sent, even when empty, so stale rows get wiped.
    ReplaceShopInfo {
        region_id: u8,
        rows: Vec<ShopInfoRow>,
    },
    /// Snapshot-phase payload: full replacement of `shop_inventory` for a
    /// region. Always sent, even when empty, so stale rows get wiped.
    ReplaceShopInventories {
        region_id: u8,
        rows: Vec<ShopInventoryRow>,
    },

    InsertResource(ResourceRow),
    InsertGrowthTimer(GrowthTimerRow),
    InsertEnemy(EnemyRow),
    /// Live-phase delta: new herd spawn or an in-place change to a tracked
    /// herd's projected fields (ai params id / crumb-trail validity).
    UpsertHerd(HerdRow),
    UpsertPlayer(PlayerRow),
    UpsertPlayerState(PlayerStateRow),
    UpsertCrafts(Vec<CraftUpdateRow>),
    UpsertRecipeMeta(Vec<RecipeMetaRow>),
    DeleteRecipeMeta(Vec<i32>),
    ToggleCraftPublic(Vec<CraftPublicUpdateRow>),
    ApplyCraftProgressDeltas(Vec<CraftContributionDeltaRow>),
    ScheduleCraftExpiry(Vec<CraftExpiryRow>),
    /// Live-phase delta: full-row create for claims prism has not seen
    /// before (no matching sync-phase snapshot). This is the only path that
    /// brings a brand-new claim's `claim_info` row into existence outside of
    /// `ReplaceClaims` — `UpdateClaimInfo` below is a no-op for rows that
    /// don't exist yet.
    UpsertClaimInfo(Vec<ClaimInfoRow>),
    /// Live-phase delta: targeted field updates to existing ClaimInfo rows
    /// (name/bank/marketplace/waystone/research), sent one field at a time.
    UpdateClaimInfo(Vec<ClaimInfoUpdate>),
    /// Live-phase delta: upsert ClaimMeta rows (location + core building).
    /// Sent for every `claim_local_state` change, including a claim's first
    /// appearance — unlike ClaimInfo, meta has no separate create path.
    UpsertClaimMeta(Vec<ClaimMetaRow>),
    /// Live-phase delta: upsert ClaimSupply rows (supplies/tiles/upkeep).
    UpsertClaimSupply(Vec<ClaimSupplyRow>),
    /// Live-phase delta: a claim was removed upstream; drop it from all tables.
    DeleteClaims(Vec<u64>),
    /// Live-phase delta: upsert `claim_member` rows (new members, permission
    /// changes).
    UpsertClaimMembers(Vec<ClaimMemberRow>),
    /// Live-phase delta: membership rows removed upstream (member left/kicked).
    DeleteClaimMembers(Vec<u64>),
    /// Live-phase delta: claims that changed hands; the relay module re-derives
    /// the `owner` flag across each claim's membership rows.
    SetClaimOwners(Vec<ClaimOwnerRow>),
    /// Live-phase delta: upsert `trade_order` rows (new orders, stock changes).
    UpsertTradeOrders(Vec<TradeOrderRow>),
    /// Live-phase delta: trade orders removed upstream.
    DeleteTradeOrders(Vec<u64>),
    /// Live-phase delta: a shop's claim changed; the relay module updates
    /// every order in that shop.
    SetShopClaims(Vec<ShopClaimRow>),
    /// Live-phase delta: shops placed/stowed/destroyed; the relay module
    /// re-flags every order in that shop.
    SetShopActive(Vec<ShopActiveRow>),
    /// Live-phase delta: whole `shop_info` rows for shops placed/built or whose
    /// metadata changed.
    UpsertShopInfo(Vec<ShopInfoRow>),
    /// Live-phase delta: shops stowed or destroyed.
    DeleteShopInfo(Vec<u64>),
    /// Live-phase delta: one half (items or cargo) of a shop's inventory each.
    UpdateShopInventories(Vec<ShopInventoryUpdateRow>),
    /// Completed sales (both the sync-phase backlog and live-phase rows). The
    /// relay module keeps these for 24h.
    InsertTradeEvents(Vec<TradeEventRow>),
    /// Full `region` rows. Regions are few (~25 world-wide) and near-static, so
    /// both the snapshot and live-phase changes send whole rows.
    UpsertRegions(Vec<RegionRow>),

    DeleteResource(u64),
    DeleteEnemy(u64),
    DeleteHerd(u64),

    /// Live-phase delta: update location of an existing player or enemy.
    /// The relay module resolves which table to update.
    MoveMobileEntities(Vec<MobileMoveRow>),
    /// Live-phase delta: mark players as online (signed_in_player_state insert).
    SetPlayersOnline(Vec<u64>),
    /// Live-phase delta: mark players as offline (signed_in_player_state delete).
    SetPlayersOffline(Vec<u64>),
    /// Live-phase delta: rename players (player_username_state update for known entity).
    RenamePlayers(Vec<PlayerRenameRow>),
}

impl RelayMsg {
    /// Stable metric label for this message type, e.g. `resource_insert`,
    /// `claim_delete`. Exhaustive so new variants must pick a label.
    pub fn kind(&self) -> &'static str {
        match self {
            RelayMsg::ReplaceResources { .. } => "resource_replace",
            RelayMsg::ReplaceGrowthTimers { .. } => "growth_timer_replace",
            RelayMsg::ReplaceEnemies { .. } => "enemy_replace",
            RelayMsg::ReplaceHerds { .. } => "herd_replace",
            RelayMsg::ReplacePlayers { .. } => "player_replace",
            RelayMsg::ReplacePlayerStates { .. } => "player_state_replace",
            RelayMsg::ReplaceCrafts { .. } => "craft_replace",
            RelayMsg::ReconcileCrafts { .. } => "craft_reconcile",
            RelayMsg::ReplaceClaims { .. } => "claim_replace",
            RelayMsg::ReplaceClaimMembers { .. } => "claim_member_replace",
            RelayMsg::ReplaceTradeOrders { .. } => "trade_order_replace",
            RelayMsg::ReplaceShopInfo { .. } => "shop_info_replace",
            RelayMsg::ReplaceShopInventories { .. } => "shop_inventory_replace",
            RelayMsg::InsertResource(_) => "resource_insert",
            RelayMsg::InsertGrowthTimer(_) => "growth_timer_insert",
            RelayMsg::InsertEnemy(_) => "enemy_insert",
            RelayMsg::UpsertHerd(_) => "herd_upsert",
            RelayMsg::UpsertPlayer(_) => "player_upsert",
            RelayMsg::UpsertPlayerState(_) => "player_state_upsert",
            RelayMsg::UpsertCrafts(_) => "craft_upsert",
            RelayMsg::UpsertRecipeMeta(_) => "recipe_meta_upsert",
            RelayMsg::DeleteRecipeMeta(_) => "recipe_meta_delete",
            RelayMsg::ToggleCraftPublic(_) => "craft_public",
            RelayMsg::ApplyCraftProgressDeltas(_) => "craft_progress",
            RelayMsg::ScheduleCraftExpiry(_) => "craft_expiry",
            RelayMsg::UpsertClaimInfo(_) => "claim_info_upsert",
            RelayMsg::UpdateClaimInfo(_) => "claim_info_update",
            RelayMsg::UpsertClaimMeta(_) => "claim_meta_upsert",
            RelayMsg::UpsertClaimSupply(_) => "claim_supply_upsert",
            RelayMsg::DeleteClaims(_) => "claim_delete",
            RelayMsg::UpsertClaimMembers(_) => "claim_member_upsert",
            RelayMsg::DeleteClaimMembers(_) => "claim_member_delete",
            RelayMsg::SetClaimOwners(_) => "claim_owner_set",
            RelayMsg::UpsertTradeOrders(_) => "trade_order_upsert",
            RelayMsg::DeleteTradeOrders(_) => "trade_order_delete",
            RelayMsg::SetShopClaims(_) => "shop_claim_set",
            RelayMsg::SetShopActive(_) => "shop_active_set",
            RelayMsg::UpsertShopInfo(_) => "shop_info_upsert",
            RelayMsg::DeleteShopInfo(_) => "shop_info_delete",
            RelayMsg::UpdateShopInventories(_) => "shop_inventory_update",
            RelayMsg::InsertTradeEvents(_) => "trade_event_insert",
            RelayMsg::UpsertRegions(_) => "region_upsert",
            RelayMsg::DeleteResource(_) => "resource_delete",
            RelayMsg::DeleteEnemy(_) => "enemy_delete",
            RelayMsg::DeleteHerd(_) => "herd_delete",
            RelayMsg::MoveMobileEntities(_) => "mobile_move",
            RelayMsg::SetPlayersOnline(_) => "player_online",
            RelayMsg::SetPlayersOffline(_) => "player_offline",
            RelayMsg::RenamePlayers(_) => "player_rename",
        }
    }
}

#[derive(Debug, Clone)]
pub struct MobileMoveRow {
    pub entity_id: u64,
    pub region_id: u8,
    pub x: i32,
    pub z: i32,
}

#[derive(Debug, Clone)]
pub struct PlayerRenameRow {
    pub entity_id: u64,
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct ResourceRow {
    pub entity_id: u64,
    pub resource_id: i32,
    pub region_id: u8,
    pub x: i32,
    pub z: i32,
}

#[derive(Debug, Clone)]
pub struct GrowthTimerRow {
    pub entity_id: u64,
    /// Unix-epoch timestamp in microseconds.
    pub end_timestamp_micros: i64,
}

#[derive(Debug, Clone)]
pub struct EnemyRow {
    pub entity_id: u64,
    pub enemy_type: i32,
    pub region_id: u8,
    pub x: i32,
    pub z: i32,
}

#[derive(Debug, Clone)]
pub struct HerdRow {
    pub entity_id: u64,
    pub enemy_type: i32,
    pub enemy_params_ai_desc_id: i32,
    pub region_id: u8,
    pub x: i32,
    pub z: i32,
}

#[derive(Debug, Clone)]
pub struct PlayerRow {
    pub entity_id: u64,
    pub region_id: u8,
    pub x: i32,
    pub z: i32,
}

#[derive(Debug, Clone)]
pub struct PlayerStateRow {
    pub entity_id: u64,
    pub region_id: u8,
    pub online: bool,
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct RecipeMetaRow {
    pub id: i32,
    pub effort_required: i32,
    pub skill_id: i32,
    pub exp_per_progress: f32,
    pub level_required: i32,
}

#[derive(Debug, Clone)]
pub struct CraftUpdateRow {
    pub entity_id: u64,
    pub owner_entity_id: u64,
    pub claim_entity_id: u64,
    pub building_entity_id: u64,
    pub first_seen_micros: i64,
    pub recipe_id: i32,
    pub count: i32,
    pub region_id: u8,
    pub public: bool,
    pub progress: i32,
    pub last_seen_micros: i64,
    pub building_desc_id: i32,
}

/// Why a craft's upstream row went away. Maps onto the `Claimed`/`Removed`
/// arms of `relay_bindings::CraftStatus` — prism never expires a craft as
/// `Active`, that state is stamped by the relay module on upsert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CraftExpiryStatus {
    #[allow(dead_code)]
    Claimed, // Currently not used, but might be again in the future
    Removed,
}

/// A craft whose upstream `progressive_action_state` row was deleted. The relay
/// module stamps `status` onto the craft and drops the row 24h later, so
/// consumers can tell an active craft from a canceled/removed one in the meantime.
#[derive(Debug, Clone)]
pub struct CraftExpiryRow {
    pub craft_id: u64,
    pub status: CraftExpiryStatus,
}

#[derive(Debug, Clone)]
pub struct CraftPublicUpdateRow {
    pub craft_id: u64,
    pub public: bool,
}

#[derive(Debug, Clone)]
pub struct CraftContributionDeltaRow {
    pub craft_id: u64,
    pub player_id: u64,
    pub progress_delta: i32,
    pub progress_total: i32,
    pub last_seen_micros: i64,
}

#[derive(Debug, Clone)]
pub struct ClaimMetaRow {
    pub entity_id: u64,
    pub region_id: u8,
    pub x: i32,
    pub z: i32,
    pub building_desc_id: i32,
}

#[derive(Debug, Clone)]
pub struct ClaimInfoRow {
    pub entity_id: u64,
    pub region_id: u8,
    pub name: String,
    pub bank: bool,
    pub marketplace: bool,
    pub waystone: bool,
    pub research: Vec<i32>,
}

/// A single field of a `ClaimInfo` row that can change independently of the
/// others (name, bank/marketplace/waystone presence, learned research).
#[derive(Debug, Clone)]
pub enum ClaimInfoField {
    Name(String),
    Bank(bool),
    Marketplace(bool),
    Waystone(bool),
    Research(Vec<i32>),
}

/// A targeted update to one field of an existing ClaimInfo row.
#[derive(Debug, Clone)]
pub struct ClaimInfoUpdate {
    pub entity_id: u64,
    pub field: ClaimInfoField,
}

#[derive(Debug, Clone)]
pub struct ClaimSupplyRow {
    pub entity_id: u64,
    pub region_id: u8,
    pub supplies: i32,
    pub num_tiles: u32,
    pub num_tile_neighbors: u32,
    pub building_maintenance: f32,
}

/// One `claim_member_state` row projected for the relay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimMemberRow {
    /// The membership row's own entity id (not the player's, not the claim's).
    pub entity_id: u64,
    pub region_id: u8,
    pub claim_entity_id: u64,
    pub player_entity_id: u64,
    pub build: bool,
    pub inventory: bool,
    pub officer: bool,
    pub co_owner: bool,
    /// Derived from `claim_state.owner_player_entity_id` rather than read off
    /// the membership row: this player owns the claim.
    pub owner: bool,
}

/// A claim's ownership as of the latest upstream `claim_state` row.
#[derive(Debug, Clone)]
pub struct ClaimOwnerRow {
    pub claim_entity_id: u64,
    /// `claim_state.owner_player_entity_id`; 0 when unknown/unowned.
    pub owner_player_entity_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemKind {
    Item,
    Cargo,
}

/// Upstream `ItemStack`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemStackRow {
    pub item_id: i32,
    pub quantity: i32,
    pub kind: ItemKind,
    pub durability: Option<i32>,
}

/// One player-set `trade_order_state` row with its shop's claim joined in. The
/// relay's `shop_name` column is left empty (see `ShopInfoRow`).
#[derive(Debug, Clone)]
pub struct TradeOrderRow {
    /// Upstream `trade_order_state.entity_id`.
    pub id: u64,
    pub shop_entity_id: u64,
    pub remaining_stock: i32,
    pub offer_items: Vec<ItemStackRow>,
    pub required_items: Vec<ItemStackRow>,
    pub claim_entity_id: u64,
    pub region_id: u8,
    /// The shop is in the world (has a `barter_stall_state` row).
    pub active: bool,
}

/// Which kind of shop a `shop_info` row is, with its upstream description id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShopKind {
    /// `building_state.building_description_id`
    BarterStall(i32),
    /// `deployable_state_v2.deployable_description_id`
    TraderStand(i32),
    Unknown,
}

/// A shop's current claim (0 when none), applied to all of its trade orders.
#[derive(Debug, Clone)]
pub struct ShopClaimRow {
    pub shop_entity_id: u64,
    pub claim_entity_id: u64,
}

/// Upstream `Pocket`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PocketRow {
    pub volume: i32,
    pub contents: Option<ItemStackRow>,
    pub locked: bool,
}

/// One relay `shop_info` row: a shop in the world (`barter_stall_state`) and
/// its metadata.
#[derive(Debug, Clone)]
pub struct ShopInfoRow {
    pub shop_entity_id: u64,
    pub region_id: u8,
    pub claim_entity_id: u64,
    pub shop_name: String,
    /// `deployable_state_v2.owner_id`; 0 for buildings / unknown shops.
    pub player_owner_id: u64,
    pub shop_type: ShopKind,
}

/// Whether a shop's orders are tradeable (the shop is in the world).
#[derive(Debug, Clone)]
pub struct ShopActiveRow {
    pub shop_entity_id: u64,
    pub active: bool,
}

/// One relay `shop_inventory` row: all of a shop's storage as one inventory,
/// item pockets before `cargo_index`, cargo pockets after.
#[derive(Debug, Clone)]
pub struct ShopInventoryRow {
    pub shop_entity_id: u64,
    pub region_id: u8,
    pub pockets: Vec<PocketRow>,
    pub cargo_index: u32,
}

/// Which half of a `shop_inventory` row an update replaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InventoryPartKind {
    Items,
    Cargo,
}

/// Replace one half of a shop's inventory; empty `pockets` clears it.
#[derive(Debug, Clone)]
pub struct ShopInventoryUpdateRow {
    pub shop_entity_id: u64,
    pub region_id: u8,
    pub part: InventoryPartKind,
    pub pockets: Vec<PocketRow>,
}

/// One `barter_stall_inventory_event` row. Only `reason = Sale` rows with a
/// trade order id and amount are ever constructed (see
/// `TradeEventRow::from_upstream`), so the reason is implicit and the batcher
/// stamps `Sale`.
#[derive(Debug, Clone)]
pub struct TradeEventRow {
    pub region_id: u8,
    pub shop_entity_id: u64,
    pub claim_entity_id: u64,
    pub actor_entity_id: u64,
    pub trade_order_entity_id: u64,
    pub trade_amount: i32,
    pub added_items: Vec<ItemStackRow>,
    pub removed_items: Vec<ItemStackRow>,
    pub treasury_coins_added: i32,
    pub treasury_coins_removed: i32,
    pub timestamp_micros: i64,
}

/// Three upstream region tables (`world_region_name_state`,
/// `world_region_state`, `region_control_info`) collated into one relay
/// `region` row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegionRow {
    pub id: u8,
    pub name: String,
    pub min_chunk_x: u16,
    pub min_chunk_z: u16,
    pub width_chunks: u16,
    pub height_chunks: u16,
    pub initialized: bool,
    pub allow_players: bool,
    pub allow_player_spawns: bool,
}

pub async fn run(
    config: Arc<Config>,
    rx: Receiver<RelayMsg>,
    shutdown: SharedShutdown,
) -> Result<()> {
    if !config.pipelines.any_enabled() {
        info!("relay: no pipelines enabled, skipping relay subsystem");
        return Ok(());
    }
    batcher::run(config, rx, shutdown).await
}
