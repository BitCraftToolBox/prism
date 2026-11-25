//! Latency-tiered batcher for the relay sink.
//!
//! Six flush timers: players ~500ms, enemies ~1000ms, resources ~2500ms,
//! crafts ~2500ms, claims ~2500ms, trades ~1000ms.
//! Replace* messages flush immediately (in chunks to stay under the 32MB
//! WebSocket limit). Deletes are batched with their respective pipeline.
//!
//! # Reconnect behavior
//! Before every flush-tick (players, enemies, resources, crafts, claims, trades) the batcher calls
//! `ensure_connected`, which checks `conn.is_active()` and, if the connection
//! has gone away, waits `RECONNECT_DELAY` and reconnects. Any upsert/delete
//! rows buffered in `Batches` at the moment of disconnect are retained and
//! will be flushed once the new connection is up.
//! Replace* snapshot messages are re-queued to the processor by the upstream
//! task if needed — but in practice the downstream relay will simply receive
//! a fresh bulk snapshot on the next upstream reconnect cycle.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use log::{debug, error, info, warn};
use metrics::{counter, histogram};
use relay_bindings::{
    BarterStallInventoryChangeReason, ClaimInfo, ClaimInfoField as BindingsClaimInfoField,
    ClaimInfoUpdate as BindingsClaimInfoUpdate, ClaimMember, ClaimMeta,
    ClaimOwnerUpdate as BindingsClaimOwnerUpdate, ClaimSupply, CraftContributionDelta, CraftExpiry,
    CraftPublicUpdate, CraftStatus, CraftUpdate, EnemyLocation, GrowthTimerUpdate, HerdLocation,
    InventoryPart, ItemStack, ItemType, MobileMoveUpdate, PlayerLocation, PlayerRenameUpdate,
    PlayerState, Pocket, RecipeMeta, Region as BindingsRegion, ResourceLocation, ShopActiveUpdate,
    ShopClaimUpdate, ShopInfo, ShopInventory, ShopInventoryUpdate, ShopType, TradeEvent,
    TradeOrder,
};
use relay_sdk::Timestamp;
use tokio::sync::mpsc::Receiver;
use tokio::time::{Instant, interval_at};

use super::connection::{RECONNECT_DELAY, RelayConnection};
use super::{
    ClaimInfoField, ClaimInfoRow, ClaimInfoUpdate, ClaimMemberRow, ClaimMetaRow, ClaimOwnerRow,
    ClaimSupplyRow, CraftContributionDeltaRow, CraftExpiryRow, CraftExpiryStatus,
    CraftPublicUpdateRow, CraftUpdateRow, EnemyRow, GrowthTimerRow, HerdRow, InventoryPartKind,
    ItemKind, ItemStackRow, MobileMoveRow, PlayerRenameRow, PlayerRow, PlayerStateRow, PocketRow,
    RecipeMetaRow, RegionRow, RelayMsg, ResourceRow, ShopClaimRow, ShopInfoRow, ShopInventoryRow,
    ShopInventoryUpdateRow, ShopKind, TradeEventRow, TradeOrderRow,
};
use crate::config::{Config, RelayConfig};
use crate::shutdown::SharedShutdown;

const PLAYER_FLUSH_MS: u64 = 500;
const ENEMY_FLUSH_MS: u64 = 1000;
const RESOURCE_FLUSH_MS: u64 = 1000;
const CRAFT_FLUSH_MS: u64 = 500;
const CLAIM_FLUSH_MS: u64 = 2500;
const TRADE_FLUSH_MS: u64 = 1000;

const MAX_BATCH: usize = 50_000;

/// Max rows per reducer call for bulk Replace messages.
/// Each ResourceLocation row is ~21 bytes (BSATN); 500 000 rows ≈ 10 MB,
/// well under the 32 MB WebSocket message limit.
const BULK_REPLACE_CHUNK: usize = 500_000;
/// `shop_inventory` rows carry whole inventories (up to ~1 KB: 52 pockets for
/// the largest stall), so they chunk far smaller than the other tables to stay
/// under the 32MB WebSocket limit.
const SHOP_INVENTORY_REPLACE_CHUNK: usize = 10_000;
/// Flush threshold for pending `shop_inventory` updates, sized like the chunk above.
const SHOP_INVENTORY_MAX_BATCH: usize = 10_000;

#[derive(Default)]
struct Batches {
    resource_inserts: Vec<ResourceLocation>,
    resource_deletes: Vec<u64>,
    growth_timer_inserts: Vec<GrowthTimerUpdate>,
    enemy_inserts: Vec<EnemyLocation>,
    enemy_deletes: Vec<u64>,
    herd_upserts: Vec<HerdLocation>,
    herd_deletes: Vec<u64>,
    player_upserts: Vec<PlayerLocation>,
    player_deletes: Vec<u64>,
    player_state_upserts: Vec<PlayerState>,
    player_state_deletes: Vec<u64>,
    /// Live-phase: location updates for existing entities (relay resolves type).
    mobile_moves: Vec<MobileMoveUpdate>,
    /// Live-phase: entity_ids to mark online.
    player_online_ids: Vec<u64>,
    /// Live-phase: entity_ids to mark offline.
    player_offline_ids: Vec<u64>,
    /// Live-phase: name-only updates for existing player_state rows.
    player_renames: Vec<PlayerRenameUpdate>,
    craft_upserts: Vec<CraftUpdate>,
    recipe_upserts: Vec<RecipeMeta>,
    recipe_deletes: Vec<i32>,
    craft_public_updates: Vec<CraftPublicUpdate>,
    craft_progress_deltas: Vec<CraftContributionDelta>,
    craft_expiries: Vec<CraftExpiry>,
    claim_info_creates: Vec<ClaimInfo>,
    claim_info_updates: Vec<BindingsClaimInfoUpdate>,
    claim_meta_upserts: Vec<ClaimMeta>,
    claim_supply_upserts: Vec<ClaimSupply>,
    claim_deletes: Vec<u64>,
    claim_member_upserts: Vec<ClaimMember>,
    claim_member_deletes: Vec<u64>,
    claim_owner_updates: Vec<BindingsClaimOwnerUpdate>,
    trade_order_upserts: Vec<TradeOrder>,
    trade_order_deletes: Vec<u64>,
    shop_claim_updates: Vec<ShopClaimUpdate>,
    /// Pending `shop_info` changes, last write wins: `Some` upserts, `None`
    /// deletes, so an upsert/delete sequence within one flush keeps its order.
    shop_info_changes: hashbrown::HashMap<u64, Option<ShopInfo>>,
    /// Pending order `active` flags per shop, last write wins.
    shop_active_changes: hashbrown::HashMap<u64, bool>,
    /// Pending inventory half-updates, last write wins per (shop, half): a hot
    /// shop's many inventory changes within one flush window collapse to one.
    /// The halves are independent, so cross-key order does not matter.
    shop_inventory_updates: hashbrown::HashMap<(u64, InventoryPartKind), ShopInventoryUpdate>,
    trade_event_inserts: Vec<TradeEvent>,
}

fn to_resource_location(r: &ResourceRow) -> ResourceLocation {
    ResourceLocation {
        entity_id: r.entity_id,
        resource_id: r.resource_id,
        region_id: r.region_id,
        x: r.x,
        z: r.z,
    }
}
fn to_enemy_location(r: &EnemyRow) -> EnemyLocation {
    EnemyLocation {
        entity_id: r.entity_id,
        enemy_type: r.enemy_type,
        region_id: r.region_id,
        x: r.x,
        z: r.z,
    }
}
fn to_herd_location(r: &HerdRow) -> HerdLocation {
    HerdLocation {
        entity_id: r.entity_id,
        enemy_type: r.enemy_type,
        enemy_params_ai_desc_id: r.enemy_params_ai_desc_id,
        region_id: r.region_id,
        x: r.x,
        z: r.z,
    }
}
fn to_growth_timer_update(r: &GrowthTimerRow) -> GrowthTimerUpdate {
    GrowthTimerUpdate {
        entity_id: r.entity_id,
        end_timestamp: Timestamp::from_micros_since_unix_epoch(r.end_timestamp_micros),
    }
}
fn to_player_location(r: &PlayerRow) -> PlayerLocation {
    PlayerLocation {
        entity_id: r.entity_id,
        region_id: r.region_id,
        x: r.x,
        z: r.z,
    }
}
fn to_player_state(r: &PlayerStateRow) -> PlayerState {
    PlayerState {
        entity_id: r.entity_id,
        region_id: r.region_id,
        online: r.online,
        name: r.name.clone(),
    }
}
fn to_mobile_move_update(r: &MobileMoveRow) -> MobileMoveUpdate {
    MobileMoveUpdate {
        entity_id: r.entity_id,
        region_id: r.region_id,
        x: r.x,
        z: r.z,
    }
}
fn to_player_rename_update(r: &PlayerRenameRow) -> PlayerRenameUpdate {
    PlayerRenameUpdate {
        entity_id: r.entity_id,
        name: r.name.clone(),
    }
}
fn to_recipe_meta(r: &RecipeMetaRow) -> RecipeMeta {
    RecipeMeta {
        id: r.id,
        effort_required: r.effort_required,
        skill_id: r.skill_id,
        exp_per_progress: r.exp_per_progress,
        level_required: r.level_required,
    }
}
fn to_craft_update(r: &CraftUpdateRow) -> CraftUpdate {
    CraftUpdate {
        entity_id: r.entity_id,
        owner_entity_id: r.owner_entity_id,
        claim_entity_id: r.claim_entity_id,
        building_entity_id: r.building_entity_id,
        first_seen: Timestamp::from_micros_since_unix_epoch(r.first_seen_micros),
        recipe_id: r.recipe_id,
        count: r.count,
        region_id: r.region_id,
        public: r.public,
        progress: r.progress,
        last_seen: Timestamp::from_micros_since_unix_epoch(r.last_seen_micros),
        building_desc_id: r.building_desc_id,
    }
}
fn to_craft_expiry(r: &CraftExpiryRow) -> CraftExpiry {
    CraftExpiry {
        craft_id: r.craft_id,
        status: match r.status {
            CraftExpiryStatus::Claimed => CraftStatus::Claimed,
            CraftExpiryStatus::Removed => CraftStatus::Removed,
        },
    }
}
fn to_craft_public_update(r: &CraftPublicUpdateRow) -> CraftPublicUpdate {
    CraftPublicUpdate {
        craft_id: r.craft_id,
        public: r.public,
    }
}
fn to_craft_progress_delta(r: &CraftContributionDeltaRow) -> CraftContributionDelta {
    CraftContributionDelta {
        craft_id: r.craft_id,
        player_id: r.player_id,
        progress_delta: r.progress_delta,
        progress_total: r.progress_total,
        last_seen: Timestamp::from_micros_since_unix_epoch(r.last_seen_micros),
    }
}
fn to_claim_meta(r: &ClaimMetaRow) -> ClaimMeta {
    ClaimMeta {
        entity_id: r.entity_id,
        region_id: r.region_id,
        x: r.x,
        z: r.z,
        building_desc_id: r.building_desc_id,
    }
}
fn to_claim_info(r: &ClaimInfoRow) -> ClaimInfo {
    ClaimInfo {
        entity_id: r.entity_id,
        region_id: r.region_id,
        name: r.name.clone(),
        bank: r.bank,
        marketplace: r.marketplace,
        waystone: r.waystone,
        research: r.research.clone(),
    }
}
fn to_claim_info_field(f: &ClaimInfoField) -> BindingsClaimInfoField {
    match f {
        ClaimInfoField::Name(name) => BindingsClaimInfoField::Name(name.clone()),
        ClaimInfoField::Bank(bank) => BindingsClaimInfoField::Bank(*bank),
        ClaimInfoField::Marketplace(marketplace) => {
            BindingsClaimInfoField::Marketplace(*marketplace)
        }
        ClaimInfoField::Waystone(waystone) => BindingsClaimInfoField::Waystone(*waystone),
        ClaimInfoField::Research(research) => BindingsClaimInfoField::Research(research.clone()),
    }
}
fn to_claim_info_update(r: &ClaimInfoUpdate) -> BindingsClaimInfoUpdate {
    BindingsClaimInfoUpdate {
        entity_id: r.entity_id,
        field: to_claim_info_field(&r.field),
    }
}
fn to_claim_member(r: &ClaimMemberRow) -> ClaimMember {
    ClaimMember {
        entity_id: r.entity_id,
        region_id: r.region_id,
        claim_entity_id: r.claim_entity_id,
        player_entity_id: r.player_entity_id,
        build: r.build,
        inventory: r.inventory,
        officer: r.officer,
        co_owner: r.co_owner,
        owner: r.owner,
    }
}
fn to_claim_owner_update(r: &ClaimOwnerRow) -> BindingsClaimOwnerUpdate {
    BindingsClaimOwnerUpdate {
        claim_entity_id: r.claim_entity_id,
        owner_player_entity_id: r.owner_player_entity_id,
    }
}
fn to_region(r: &RegionRow) -> BindingsRegion {
    BindingsRegion {
        id: r.id,
        name: r.name.clone(),
        min_chunk_x: r.min_chunk_x,
        min_chunk_z: r.min_chunk_z,
        width_chunks: r.width_chunks,
        height_chunks: r.height_chunks,
        initialized: r.initialized,
        allow_players: r.allow_players,
        allow_player_spawns: r.allow_player_spawns,
    }
}
fn to_claim_supply(r: &ClaimSupplyRow) -> ClaimSupply {
    ClaimSupply {
        entity_id: r.entity_id,
        region_id: r.region_id,
        supplies: r.supplies,
        num_tiles: r.num_tiles,
        num_tile_neighbors: r.num_tile_neighbors,
        building_maintenance: r.building_maintenance,
    }
}

fn to_item_stack(r: &ItemStackRow) -> ItemStack {
    ItemStack {
        item_id: r.item_id,
        quantity: r.quantity,
        item_type: match r.kind {
            ItemKind::Item => ItemType::Item,
            ItemKind::Cargo => ItemType::Cargo,
        },
        durability: r.durability,
    }
}
fn to_trade_order(r: &TradeOrderRow) -> TradeOrder {
    TradeOrder {
        id: r.id,
        shop_entity_id: r.shop_entity_id,
        remaining_stock: r.remaining_stock,
        offer_items: r.offer_items.iter().map(to_item_stack).collect(),
        required_items: r.required_items.iter().map(to_item_stack).collect(),
        claim_entity_id: r.claim_entity_id,
        region_id: r.region_id,
        // Unused column; the name lives on `shop_info`.
        shop_name: String::new(),
        active: r.active,
    }
}
fn to_shop_claim_update(r: &ShopClaimRow) -> ShopClaimUpdate {
    ShopClaimUpdate {
        shop_entity_id: r.shop_entity_id,
        claim_entity_id: r.claim_entity_id,
    }
}
fn to_pocket(r: &PocketRow) -> Pocket {
    Pocket {
        volume: r.volume,
        contents: r.contents.as_ref().map(to_item_stack),
        locked: r.locked,
    }
}
fn to_shop_info(r: &ShopInfoRow) -> ShopInfo {
    ShopInfo {
        shop_entity_id: r.shop_entity_id,
        region_id: r.region_id,
        claim_entity_id: r.claim_entity_id,
        shop_name: r.shop_name.clone(),
        player_owner_id: r.player_owner_id,
        shop_type: match r.shop_type {
            ShopKind::BarterStall(id) => ShopType::BarterStall(id),
            ShopKind::TraderStand(id) => ShopType::TraderStand(id),
            ShopKind::Unknown => ShopType::Unknown(0),
        },
    }
}
fn to_shop_inventory(r: &ShopInventoryRow) -> ShopInventory {
    ShopInventory {
        shop_entity_id: r.shop_entity_id,
        region_id: r.region_id,
        pockets: r.pockets.iter().map(to_pocket).collect(),
        cargo_index: r.cargo_index,
    }
}
fn to_shop_inventory_update(r: &ShopInventoryUpdateRow) -> ShopInventoryUpdate {
    ShopInventoryUpdate {
        shop_entity_id: r.shop_entity_id,
        region_id: r.region_id,
        part: match r.part {
            InventoryPartKind::Items => InventoryPart::Items,
            InventoryPartKind::Cargo => InventoryPart::Cargo,
        },
        pockets: r.pockets.iter().map(to_pocket).collect(),
    }
}
fn to_trade_event(r: &TradeEventRow) -> TradeEvent {
    TradeEvent {
        // Auto-inc: the relay module ignores this.
        id: 0,
        region_id: r.region_id,
        shop_entity_id: r.shop_entity_id,
        claim_entity_id: r.claim_entity_id,
        actor_entity_id: r.actor_entity_id,
        // Prism only forwards sales (see TradeEventRow::from_upstream).
        reason: BarterStallInventoryChangeReason::Sale,
        trade_order_entity_id: Some(r.trade_order_entity_id),
        trade_amount: Some(r.trade_amount),
        added_items: r.added_items.iter().map(to_item_stack).collect(),
        removed_items: r.removed_items.iter().map(to_item_stack).collect(),
        treasury_coins_added: r.treasury_coins_added,
        treasury_coins_removed: r.treasury_coins_removed,
        timestamp: Timestamp::from_micros_since_unix_epoch(r.timestamp_micros),
    }
}

/// Attempt to connect, retrying with backoff until successful or shutdown.
/// Returns `None` if shutdown was triggered before a connection was made.
async fn connect_with_retry(
    relay: &RelayConfig,
    shutdown: &SharedShutdown,
) -> Option<RelayConnection> {
    loop {
        match RelayConnection::connect(relay).await {
            Ok(c) => return Some(c),
            Err(e) => {
                error!("relay batcher: connection failed: {e:?}; retrying in {RECONNECT_DELAY:?}");
                let sig = shutdown.lock().await.register()?;
                tokio::select! {
                    _ = sig => return None,
                    _ = tokio::time::sleep(RECONNECT_DELAY) => {}
                }
            }
        }
    }
}

/// If the connection is no longer active, reconnect in place.
/// Returns `false` if shutdown was triggered and the caller should exit.
async fn ensure_connected(
    conn: &mut RelayConnection,
    relay: &RelayConfig,
    shutdown: &SharedShutdown,
) -> bool {
    if conn.is_active() {
        return true;
    }
    warn!("relay batcher: connection lost, reconnecting...");
    counter!("prism_relay_reconnect_total").increment(1);
    match connect_with_retry(relay, shutdown).await {
        Some(new_conn) => {
            let old = std::mem::replace(conn, new_conn);
            old.disconnect();
            info!("relay batcher: reconnected");
            true
        }
        None => false,
    }
}

pub async fn run(
    config: Arc<Config>,
    mut rx: Receiver<RelayMsg>,
    shutdown: SharedShutdown,
) -> Result<()> {
    info!("relay batcher: starting");

    // Safety: validated at config-load time — relay config is always present
    // when any pipeline is enabled, and run() is only called in that case.
    let relay = config
        .relay
        .as_ref()
        .expect("relay config required when pipelines are enabled");

    let Some(initial) = connect_with_retry(relay, &shutdown).await else {
        return Ok(());
    };
    let mut conn = initial;
    info!("relay batcher: connected, starting flush loops");

    let Some(shutdown_signal) = shutdown.lock().await.register() else {
        conn.disconnect();
        return Ok(());
    };
    tokio::pin!(shutdown_signal);

    let now = Instant::now();
    let mut player_tick = interval_at(
        now + Duration::from_millis(PLAYER_FLUSH_MS),
        Duration::from_millis(PLAYER_FLUSH_MS),
    );
    let mut enemy_tick = interval_at(
        now + Duration::from_millis(ENEMY_FLUSH_MS),
        Duration::from_millis(ENEMY_FLUSH_MS),
    );
    let mut resource_tick = interval_at(
        now + Duration::from_millis(RESOURCE_FLUSH_MS),
        Duration::from_millis(RESOURCE_FLUSH_MS),
    );
    let mut craft_tick = interval_at(
        now + Duration::from_millis(CRAFT_FLUSH_MS),
        Duration::from_millis(CRAFT_FLUSH_MS),
    );
    let mut claim_tick = interval_at(
        now + Duration::from_millis(CLAIM_FLUSH_MS),
        Duration::from_millis(CLAIM_FLUSH_MS),
    );

    let mut trade_tick = interval_at(
        now + Duration::from_millis(TRADE_FLUSH_MS),
        Duration::from_millis(TRADE_FLUSH_MS),
    );

    let mut batches = Batches::default();

    loop {
        tokio::select! {
            biased;

            _ = &mut shutdown_signal => {
                info!("relay batcher: shutdown signal received");
                break;
            }

            msg = rx.recv() => {
                let Some(msg) = msg else {
                    info!("relay batcher: upstream channel closed");
                    break;
                };
                match msg {
                    // Bulk replace: clear region then insert in chunks.
                    // First chunk uses bulk_replace_* (which deletes existing rows for
                    // the region first); subsequent chunks use insert_* so we don't
                    // wipe what we just inserted.
                    RelayMsg::ReplaceResources { region_id, rows } => {
                        flush_resource_batch(&conn, &mut batches);
                        flush_growth_batch(&conn, &mut batches);
                        let relay_rows: Vec<ResourceLocation> = rows.iter().map(to_resource_location).collect();
                        bulk_replace_chunked(
                            relay_rows,
                            |chunk| conn.bulk_replace_resources(region_id, chunk, rows.len() as u32),
                            |chunk| conn.insert_resources(chunk),
                            "resources",
                            region_id,
                        );
                    }
                    RelayMsg::ReplaceGrowthTimers { region_id, rows } => {
                        // Growth timers depend on resource rows existing module-side.
                        flush_resource_batch(&conn, &mut batches);
                        flush_growth_batch(&conn, &mut batches);
                        let relay_rows: Vec<GrowthTimerUpdate> = rows.iter().map(to_growth_timer_update).collect();
                        bulk_replace_chunked(
                            relay_rows,
                            |chunk| conn.insert_growth_timers(chunk),
                            |chunk| conn.insert_growth_timers(chunk),
                            "growth_timers",
                            region_id,
                        );
                    }
                    RelayMsg::ReplaceEnemies { region_id, rows } => {
                        flush_enemy_batch(&conn, &mut batches);
                        let relay_rows: Vec<EnemyLocation> = rows.iter().map(to_enemy_location).collect();
                        bulk_replace_chunked(
                            relay_rows,
                            |chunk| conn.bulk_replace_enemies(region_id, chunk, rows.len() as u32),
                            |chunk| conn.insert_enemies(chunk),
                            "enemies",
                            region_id,
                        );
                    }
                    RelayMsg::ReplaceHerds { region_id, rows } => {
                        flush_herd_batch(&conn, &mut batches);
                        let relay_rows: Vec<HerdLocation> = rows.iter().map(to_herd_location).collect();
                        bulk_replace_chunked(
                            relay_rows,
                            |chunk| conn.bulk_replace_herds(region_id, chunk, rows.len() as u32),
                            |chunk| conn.upsert_herds(chunk),
                            "herds",
                            region_id,
                        );
                    }
                    RelayMsg::ReplacePlayers { region_id, rows } => {
                        flush_player_batch(&conn, &mut batches);
                        let relay_rows: Vec<PlayerLocation> = rows.iter().map(to_player_location).collect();
                        bulk_replace_chunked(
                            relay_rows,
                            |chunk| conn.bulk_replace_players(region_id, chunk, rows.len() as u32),
                            |chunk| conn.upsert_players(chunk),
                            "players",
                            region_id,
                        );
                    }
                    RelayMsg::ReplacePlayerStates { region_id, rows } => {
                        flush_player_state_batch(&conn, &mut batches);
                        let relay_rows: Vec<PlayerState> = rows.iter().map(to_player_state).collect();
                        bulk_replace_chunked(
                            relay_rows,
                            |chunk| conn.bulk_replace_player_states(region_id, chunk, rows.len() as u32),
                            |chunk| conn.upsert_player_states(chunk),
                            "player_states",
                            region_id,
                        );
                    }
                    RelayMsg::ReplaceCrafts { region_id, recipe_rows, rows } => {
                        flush_craft_batch(&conn, &mut batches);
                        if !recipe_rows.is_empty() {
                            let recipes: Vec<RecipeMeta> = recipe_rows.iter().map(to_recipe_meta).collect();
                            if let Err(e) = conn.upsert_recipe_meta(recipes) {
                                warn!("relay: upsert_recipe_meta: {e:?}");
                            }
                        }
                        let relay_rows: Vec<CraftUpdate> = rows.iter().map(to_craft_update).collect();
                        bulk_replace_chunked(
                            relay_rows,
                            |chunk| conn.upsert_crafts(chunk),
                            |chunk| conn.upsert_crafts(chunk),
                            "crafts",
                            region_id,
                        );
                    }
                    RelayMsg::ReconcileCrafts { region_id, craft_ids } => {
                        flush_craft_batch(&conn, &mut batches);
                        info!(
                            "relay: {} reconcile_crafts count={}",
                            region_id,
                            craft_ids.len()
                        );
                        if let Err(e) = conn.reconcile_crafts(region_id, craft_ids) {
                            warn!("relay: reconcile_crafts: {e:?}");
                        }
                    }
                    RelayMsg::ReplaceClaims { region_id, meta_rows, info_rows, supply_rows } => {
                        flush_claim_batch(&conn, &mut batches);
                        let meta: Vec<ClaimMeta> = meta_rows.iter().map(to_claim_meta).collect();
                        let info: Vec<ClaimInfo> = info_rows.iter().map(to_claim_info).collect();
                        let supply: Vec<ClaimSupply> = supply_rows.iter().map(to_claim_supply).collect();
                        info!(
                            "relay: {} bulk_replace_claims meta={} info={} supply={}",
                            region_id, meta.len(), info.len(), supply.len()
                        );
                        if let Err(e) = conn.bulk_replace_claims(region_id, meta, info, supply) {
                            warn!("relay: bulk_replace_claims: {e:?}");
                        }
                    }
                    RelayMsg::ReplaceClaimMembers { region_id, rows } => {
                        flush_claim_member_batch(&conn, &mut batches);
                        let relay_rows: Vec<ClaimMember> = rows.iter().map(to_claim_member).collect();
                        bulk_replace_chunked(
                            relay_rows,
                            |chunk| conn.bulk_replace_claim_members(region_id, chunk),
                            |chunk| conn.upsert_claim_members(chunk),
                            "claim_members",
                            region_id,
                        );
                    }
                    RelayMsg::ReplaceTradeOrders { region_id, rows } => {
                        flush_trade_batch(&conn, &mut batches);
                        let relay_rows: Vec<TradeOrder> = rows.iter().map(to_trade_order).collect();
                        // Unlike the chunked replaces above, an empty set must still
                        // go through so stale orders for the region get wiped.
                        info!(
                            "relay: {} bulk_replace_trade_orders count={}",
                            region_id,
                            relay_rows.len()
                        );
                        let mut chunks = relay_rows.chunks(BULK_REPLACE_CHUNK);
                        let first = chunks.next().unwrap_or_default().to_vec();
                        if let Err(e) = conn.bulk_replace_trade_orders(region_id, first) {
                            warn!("relay: bulk_replace_trade_orders: {e:?}");
                        }
                        for chunk in chunks {
                            if let Err(e) = conn.upsert_trade_orders(chunk.to_vec()) {
                                warn!("relay: bulk_trade_orders chunk failed: {e:?}");
                            }
                        }
                    }
                    RelayMsg::ReplaceShopInfo { region_id, rows } => {
                        flush_trade_batch(&conn, &mut batches);
                        let relay_rows: Vec<ShopInfo> = rows.iter().map(to_shop_info).collect();
                        // As with trade orders, an empty set must still go through.
                        info!(
                            "relay: {} bulk_replace_shop_info count={}",
                            region_id,
                            relay_rows.len()
                        );
                        let mut chunks = relay_rows.chunks(BULK_REPLACE_CHUNK);
                        let first = chunks.next().unwrap_or_default().to_vec();
                        if let Err(e) = conn.bulk_replace_shop_info(region_id, first) {
                            warn!("relay: bulk_replace_shop_info: {e:?}");
                        }
                        for chunk in chunks {
                            if let Err(e) = conn.upsert_shop_info(chunk.to_vec()) {
                                warn!("relay: bulk_shop_info chunk failed: {e:?}");
                            }
                        }
                    }
                    RelayMsg::ReplaceShopInventories { region_id, rows } => {
                        flush_trade_batch(&conn, &mut batches);
                        let relay_rows: Vec<ShopInventory> =
                            rows.iter().map(to_shop_inventory).collect();
                        // As with trade orders, an empty set must still go through.
                        info!(
                            "relay: {} bulk_replace_shop_inventories count={}",
                            region_id,
                            relay_rows.len()
                        );
                        let mut chunks = relay_rows.chunks(SHOP_INVENTORY_REPLACE_CHUNK);
                        let first = chunks.next().unwrap_or_default().to_vec();
                        if let Err(e) = conn.bulk_replace_shop_inventories(region_id, first) {
                            warn!("relay: bulk_replace_shop_inventories: {e:?}");
                        }
                        // Later chunks go through the half-update reducer: a full
                        // row is just its item half plus its cargo half.
                        for chunk in chunks {
                            let updates = chunk
                                .iter()
                                .flat_map(|inv| {
                                    let split = (inv.cargo_index as usize).min(inv.pockets.len());
                                    [
                                        (InventoryPart::Items, inv.pockets[..split].to_vec()),
                                        (InventoryPart::Cargo, inv.pockets[split..].to_vec()),
                                    ]
                                    .into_iter()
                                    .map(|(part, pockets)| ShopInventoryUpdate {
                                        shop_entity_id: inv.shop_entity_id,
                                        region_id: inv.region_id,
                                        part,
                                        pockets,
                                    })
                                })
                                .collect();
                            if let Err(e) = conn.update_shop_inventories(updates) {
                                warn!("relay: bulk_shop_inventories chunk failed: {e:?}");
                            }
                        }
                    }
                    RelayMsg::InsertResource(row) => {
                        batches.resource_inserts.push(to_resource_location(&row));
                        if batches.resource_inserts.len() >= MAX_BATCH { flush_resource_batch(&conn, &mut batches); }
                    }
                    RelayMsg::InsertGrowthTimer(row) => {
                        batches.growth_timer_inserts.push(to_growth_timer_update(&row));
                        if batches.growth_timer_inserts.len() >= MAX_BATCH {
                            flush_resource_batch(&conn, &mut batches);
                            flush_growth_batch(&conn, &mut batches);
                        }
                    }
                    RelayMsg::InsertEnemy(row) => {
                        batches.enemy_inserts.push(to_enemy_location(&row));
                        if batches.enemy_inserts.len() >= MAX_BATCH { flush_enemy_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertPlayer(row) => {
                        batches.player_upserts.push(to_player_location(&row));
                        if batches.player_upserts.len() >= MAX_BATCH { flush_player_batch(&conn, &mut batches); }
                    }
                    RelayMsg::DeleteResource(id) => {
                        batches.resource_deletes.push(id);
                        if batches.resource_deletes.len() >= MAX_BATCH { flush_resource_batch(&conn, &mut batches); }
                    }
                    RelayMsg::DeleteEnemy(id) => {
                        batches.enemy_deletes.push(id);
                        if batches.enemy_deletes.len() >= MAX_BATCH { flush_enemy_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertHerd(row) => {
                        batches.herd_upserts.push(to_herd_location(&row));
                        if batches.herd_upserts.len() >= MAX_BATCH { flush_herd_batch(&conn, &mut batches); }
                    }
                    RelayMsg::DeleteHerd(id) => {
                        batches.herd_deletes.push(id);
                        if batches.herd_deletes.len() >= MAX_BATCH { flush_herd_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertPlayerState(row) => {
                        batches.player_state_upserts.push(to_player_state(&row));
                        if batches.player_state_upserts.len() >= MAX_BATCH { flush_player_state_batch(&conn, &mut batches); }
                    }
                    RelayMsg::MoveMobileEntities(moves) => {
                        batches.mobile_moves.extend(moves.iter().map(to_mobile_move_update));
                        if batches.mobile_moves.len() >= MAX_BATCH { flush_mobile_moves(&conn, &mut batches); }
                    }
                    RelayMsg::SetPlayersOnline(ids) => {
                        batches.player_online_ids.extend(ids);
                        if batches.player_online_ids.len() >= MAX_BATCH { flush_player_online(&conn, &mut batches); }
                    }
                    RelayMsg::SetPlayersOffline(ids) => {
                        batches.player_offline_ids.extend(ids);
                        if batches.player_offline_ids.len() >= MAX_BATCH { flush_player_offline(&conn, &mut batches); }
                    }
                    RelayMsg::RenamePlayers(renames) => {
                        batches.player_renames.extend(renames.iter().map(to_player_rename_update));
                        if batches.player_renames.len() >= MAX_BATCH { flush_player_renames(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertCrafts(rows) => {
                        batches.craft_upserts.extend(rows.iter().map(to_craft_update));
                        if batches.craft_upserts.len() >= MAX_BATCH { flush_craft_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertRecipeMeta(rows) => {
                        batches.recipe_upserts.extend(rows.iter().map(to_recipe_meta));
                        if batches.recipe_upserts.len() >= MAX_BATCH { flush_craft_batch(&conn, &mut batches); }
                    }
                    RelayMsg::DeleteRecipeMeta(ids) => {
                        batches.recipe_deletes.extend(ids);
                        if batches.recipe_deletes.len() >= MAX_BATCH { flush_craft_batch(&conn, &mut batches); }
                    }
                    RelayMsg::ToggleCraftPublic(rows) => {
                        batches.craft_public_updates.extend(rows.iter().map(to_craft_public_update));
                        if batches.craft_public_updates.len() >= MAX_BATCH { flush_craft_batch(&conn, &mut batches); }
                    }
                    RelayMsg::ApplyCraftProgressDeltas(rows) => {
                        batches.craft_progress_deltas.extend(rows.iter().map(to_craft_progress_delta));
                        if batches.craft_progress_deltas.len() >= MAX_BATCH { flush_craft_batch(&conn, &mut batches); }
                    }
                    RelayMsg::ScheduleCraftExpiry(rows) => {
                        batches.craft_expiries.extend(rows.iter().map(to_craft_expiry));
                        if batches.craft_expiries.len() >= MAX_BATCH { flush_craft_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertClaimInfo(rows) => {
                        batches.claim_info_creates.extend(rows.iter().map(to_claim_info));
                        if batches.claim_info_creates.len() >= MAX_BATCH { flush_claim_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpdateClaimInfo(rows) => {
                        batches.claim_info_updates.extend(rows.iter().map(to_claim_info_update));
                        if batches.claim_info_updates.len() >= MAX_BATCH { flush_claim_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertClaimMeta(rows) => {
                        batches.claim_meta_upserts.extend(rows.iter().map(to_claim_meta));
                        if batches.claim_meta_upserts.len() >= MAX_BATCH { flush_claim_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertClaimSupply(rows) => {
                        batches.claim_supply_upserts.extend(rows.iter().map(to_claim_supply));
                        if batches.claim_supply_upserts.len() >= MAX_BATCH { flush_claim_batch(&conn, &mut batches); }
                    }
                    RelayMsg::DeleteClaims(ids) => {
                        batches.claim_deletes.extend(ids);
                        if batches.claim_deletes.len() >= MAX_BATCH { flush_claim_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertClaimMembers(rows) => {
                        batches.claim_member_upserts.extend(rows.iter().map(to_claim_member));
                        if batches.claim_member_upserts.len() >= MAX_BATCH { flush_claim_member_batch(&conn, &mut batches); }
                    }
                    RelayMsg::DeleteClaimMembers(ids) => {
                        batches.claim_member_deletes.extend(ids);
                        if batches.claim_member_deletes.len() >= MAX_BATCH { flush_claim_member_batch(&conn, &mut batches); }
                    }
                    RelayMsg::SetClaimOwners(rows) => {
                        batches.claim_owner_updates.extend(rows.iter().map(to_claim_owner_update));
                        if batches.claim_owner_updates.len() >= MAX_BATCH { flush_claim_member_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertTradeOrders(rows) => {
                        batches.trade_order_upserts.extend(rows.iter().map(to_trade_order));
                        if batches.trade_order_upserts.len() >= MAX_BATCH { flush_trade_batch(&conn, &mut batches); }
                    }
                    RelayMsg::DeleteTradeOrders(ids) => {
                        batches.trade_order_deletes.extend(ids);
                        if batches.trade_order_deletes.len() >= MAX_BATCH { flush_trade_batch(&conn, &mut batches); }
                    }
                    RelayMsg::SetShopClaims(rows) => {
                        batches.shop_claim_updates.extend(rows.iter().map(to_shop_claim_update));
                        if batches.shop_claim_updates.len() >= MAX_BATCH { flush_trade_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpsertShopInfo(rows) => {
                        for r in &rows {
                            batches.shop_info_changes.insert(r.shop_entity_id, Some(to_shop_info(r)));
                        }
                        if batches.shop_info_changes.len() >= MAX_BATCH { flush_trade_batch(&conn, &mut batches); }
                    }
                    RelayMsg::DeleteShopInfo(ids) => {
                        for id in ids {
                            batches.shop_info_changes.insert(id, None);
                        }
                        if batches.shop_info_changes.len() >= MAX_BATCH { flush_trade_batch(&conn, &mut batches); }
                    }
                    RelayMsg::SetShopActive(rows) => {
                        for r in &rows {
                            batches.shop_active_changes.insert(r.shop_entity_id, r.active);
                        }
                        if batches.shop_active_changes.len() >= MAX_BATCH { flush_trade_batch(&conn, &mut batches); }
                    }
                    RelayMsg::UpdateShopInventories(rows) => {
                        for r in &rows {
                            batches
                                .shop_inventory_updates
                                .insert((r.shop_entity_id, r.part), to_shop_inventory_update(r));
                        }
                        if batches.shop_inventory_updates.len() >= SHOP_INVENTORY_MAX_BATCH { flush_trade_batch(&conn, &mut batches); }
                    }
                    RelayMsg::InsertTradeEvents(rows) => {
                        batches.trade_event_inserts.extend(rows.iter().map(to_trade_event));
                        if batches.trade_event_inserts.len() >= MAX_BATCH { flush_trade_batch(&conn, &mut batches); }
                    }
                    // Regions are a handful of near-static rows; batching them
                    // would only delay them behind the claim tick.
                    RelayMsg::UpsertRegions(rows) => {
                        let relay_rows: Vec<BindingsRegion> = rows.iter().map(to_region).collect();
                        info!("relay: upsert_regions count={}", relay_rows.len());
                        counter!("prism_relay_flush_rows_total", "pipeline" => "region", "op" => "upsert")
                            .increment(relay_rows.len() as u64);
                        if let Err(e) = conn.upsert_regions(relay_rows) {
                            warn!("relay: upsert_regions: {e:?}");
                        }
                    }
                }
            }

            _ = player_tick.tick() => {
                if !ensure_connected(&mut conn, relay, &shutdown).await { break; }
                histogram!("prism_relay_batch_depth", "pipeline" => "player")
                    .record((batches.player_upserts.len()
                        + batches.player_deletes.len()
                        + batches.player_state_upserts.len()
                        + batches.player_state_deletes.len()
                        + batches.mobile_moves.len()
                        + batches.player_online_ids.len()
                        + batches.player_offline_ids.len()
                        + batches.player_renames.len()) as f64);
                let t = std::time::Instant::now();
                flush_player_batch(&conn, &mut batches);
                flush_player_state_batch(&conn, &mut batches);
                flush_mobile_moves(&conn, &mut batches);
                flush_player_online(&conn, &mut batches);
                flush_player_offline(&conn, &mut batches);
                flush_player_renames(&conn, &mut batches);
                histogram!("prism_relay_flush_duration_seconds", "pipeline" => "player")
                    .record(t.elapsed().as_secs_f64());
            }
            _ = enemy_tick.tick() => {
                if !ensure_connected(&mut conn, relay, &shutdown).await { break; }
                histogram!("prism_relay_batch_depth", "pipeline" => "enemy")
                    .record((batches.enemy_inserts.len()
                        + batches.enemy_deletes.len()
                        + batches.herd_upserts.len()
                        + batches.herd_deletes.len()) as f64);
                let t = std::time::Instant::now();
                flush_enemy_batch(&conn, &mut batches);
                flush_herd_batch(&conn, &mut batches);
                histogram!("prism_relay_flush_duration_seconds", "pipeline" => "enemy")
                    .record(t.elapsed().as_secs_f64());
            }
            _ = resource_tick.tick() => {
                if !ensure_connected(&mut conn, relay, &shutdown).await { break; }
                histogram!("prism_relay_batch_depth", "pipeline" => "resource")
                    .record((batches.resource_inserts.len()
                        + batches.resource_deletes.len()
                        + batches.growth_timer_inserts.len()) as f64);
                let t = std::time::Instant::now();
                flush_resource_batch(&conn, &mut batches);
                flush_growth_batch(&conn, &mut batches);
                histogram!("prism_relay_flush_duration_seconds", "pipeline" => "resource")
                    .record(t.elapsed().as_secs_f64());
            }
            _ = craft_tick.tick() => {
                if !ensure_connected(&mut conn, relay, &shutdown).await { break; }
                histogram!("prism_relay_batch_depth", "pipeline" => "craft")
                    .record((batches.craft_upserts.len()
                        + batches.recipe_upserts.len()
                        + batches.recipe_deletes.len()
                        + batches.craft_public_updates.len()
                        + batches.craft_progress_deltas.len()
                        + batches.craft_expiries.len()) as f64);
                let t = std::time::Instant::now();
                flush_craft_batch(&conn, &mut batches);
                histogram!("prism_relay_flush_duration_seconds", "pipeline" => "craft")
                    .record(t.elapsed().as_secs_f64());
            }
            _ = claim_tick.tick() => {
                if !ensure_connected(&mut conn, relay, &shutdown).await { break; }
                histogram!("prism_relay_batch_depth", "pipeline" => "claim")
                    .record((batches.claim_info_creates.len()
                        + batches.claim_info_updates.len()
                        + batches.claim_meta_upserts.len()
                        + batches.claim_supply_upserts.len()
                        + batches.claim_deletes.len()
                        + batches.claim_member_upserts.len()
                        + batches.claim_member_deletes.len()
                        + batches.claim_owner_updates.len()) as f64);
                let t = std::time::Instant::now();
                flush_claim_batch(&conn, &mut batches);
                histogram!("prism_relay_flush_duration_seconds", "pipeline" => "claim")
                    .record(t.elapsed().as_secs_f64());
            }
            _ = trade_tick.tick() => {
                if !ensure_connected(&mut conn, relay, &shutdown).await { break; }
                histogram!("prism_relay_batch_depth", "pipeline" => "trade")
                    .record((batches.trade_order_upserts.len()
                        + batches.trade_order_deletes.len()
                        + batches.shop_claim_updates.len()
                        + batches.shop_info_changes.len()
                        + batches.shop_active_changes.len()
                        + batches.shop_inventory_updates.len()
                        + batches.trade_event_inserts.len()) as f64);
                let t = std::time::Instant::now();
                flush_trade_batch(&conn, &mut batches);
                histogram!("prism_relay_flush_duration_seconds", "pipeline" => "trade")
                    .record(t.elapsed().as_secs_f64());
            }
        }
    }

    // Final flush, then cleanly disconnect.
    flush_resource_batch(&conn, &mut batches);
    flush_growth_batch(&conn, &mut batches);
    flush_enemy_batch(&conn, &mut batches);
    flush_herd_batch(&conn, &mut batches);
    flush_player_batch(&conn, &mut batches);
    flush_player_state_batch(&conn, &mut batches);
    flush_mobile_moves(&conn, &mut batches);
    flush_player_online(&conn, &mut batches);
    flush_player_offline(&conn, &mut batches);
    flush_player_renames(&conn, &mut batches);
    flush_craft_batch(&conn, &mut batches);
    flush_claim_batch(&conn, &mut batches);
    flush_trade_batch(&conn, &mut batches);
    info!("relay batcher: disconnecting...");
    conn.disconnect();
    Ok(())
}

/// Send a large set of rows as: chunk[0] via `replace_fn` (deletes region
/// first), chunks[1..] via `upsert_fn` (insert-only).
fn bulk_replace_chunked<T, FR, FU>(
    rows: Vec<T>,
    replace_fn: FR,
    upsert_fn: FU,
    kind: &'static str,
    region: u8,
) where
    T: Clone,
    FR: Fn(Vec<T>) -> Result<()>,
    FU: Fn(Vec<T>) -> Result<()>,
{
    if rows.is_empty() {
        return;
    }
    let chunks: Vec<&[T]> = rows.chunks(BULK_REPLACE_CHUNK).collect();
    info!(
        "relay: {} bulk_replace_{kind} count={} chunks={}",
        region,
        rows.len(),
        chunks.len()
    );
    for (i, chunk) in chunks.iter().enumerate() {
        let result = if i == 0 {
            replace_fn(chunk.to_vec())
        } else {
            upsert_fn(chunk.to_vec())
        };
        if let Err(e) = result {
            warn!("relay: bulk_{kind} chunk {i} failed: {e:?}");
        }
    }
}

fn flush_resource_batch(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.resource_inserts.is_empty() {
        let rows = std::mem::take(&mut batches.resource_inserts);
        debug!("relay flush: insert_resources count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "resource", "op" => "insert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.insert_resources(rows) {
            warn!("relay: insert_resources: {e:?}");
        }
    }
    if !batches.resource_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.resource_deletes);
        debug!("relay flush: delete_resources count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "resource", "op" => "delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_resources(ids) {
            warn!("relay: delete_resources: {e:?}");
        }
    }
}

fn flush_growth_batch(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.growth_timer_inserts.is_empty() {
        let rows = std::mem::take(&mut batches.growth_timer_inserts);
        debug!("relay flush: insert_growth_timers count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "resource", "op" => "growth_insert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.insert_growth_timers(rows) {
            warn!("relay: insert_growth_timers: {e:?}");
        }
    }
}

fn flush_enemy_batch(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.enemy_inserts.is_empty() {
        let rows = std::mem::take(&mut batches.enemy_inserts);
        debug!("relay flush: insert_enemies count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "enemy", "op" => "insert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.insert_enemies(rows) {
            warn!("relay: insert_enemies: {e:?}");
        }
    }
    if !batches.enemy_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.enemy_deletes);
        debug!("relay flush: delete_enemies count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "enemy", "op" => "delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_enemies(ids) {
            warn!("relay: delete_enemies: {e:?}");
        }
    }
}

fn flush_herd_batch(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.herd_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.herd_upserts);
        debug!("relay flush: upsert_herds count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "herd", "op" => "upsert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_herds(rows) {
            warn!("relay: upsert_herds: {e:?}");
        }
    }
    if !batches.herd_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.herd_deletes);
        debug!("relay flush: delete_herds count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "herd", "op" => "delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_herds(ids) {
            warn!("relay: delete_herds: {e:?}");
        }
    }
}

fn flush_player_batch(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.player_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.player_upserts);
        debug!("relay flush: upsert_players count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "player", "op" => "upsert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_players(rows) {
            warn!("relay: upsert_players: {e:?}");
        }
    }
    if !batches.player_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.player_deletes);
        debug!("relay flush: delete_players count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "player", "op" => "delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_players(ids) {
            warn!("relay: delete_players: {e:?}");
        }
    }
}

fn flush_player_state_batch(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.player_state_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.player_state_upserts);
        debug!("relay flush: upsert_player_states count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "player", "op" => "state_upsert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_player_states(rows) {
            warn!("relay: upsert_player_states: {e:?}");
        }
    }
    if !batches.player_state_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.player_state_deletes);
        debug!("relay flush: delete_player_states count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "player", "op" => "state_delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_player_states(ids) {
            warn!("relay: delete_player_states: {e:?}");
        }
    }
}

fn flush_mobile_moves(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.mobile_moves.is_empty() {
        let moves = std::mem::take(&mut batches.mobile_moves);
        debug!("relay flush: move_mobile_entities count={}", moves.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "mobiles", "op" => "move")
            .increment(moves.len() as u64);
        if let Err(e) = conn.move_mobile_entities(moves) {
            warn!("relay: move_mobile_entities: {e:?}");
        }
    }
}

fn flush_player_online(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.player_online_ids.is_empty() {
        let ids = std::mem::take(&mut batches.player_online_ids);
        debug!("relay flush: set_players_online count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "player", "op" => "online")
            .increment(ids.len() as u64);
        if let Err(e) = conn.set_players_online(ids) {
            warn!("relay: set_players_online: {e:?}");
        }
    }
}

fn flush_player_offline(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.player_offline_ids.is_empty() {
        let ids = std::mem::take(&mut batches.player_offline_ids);
        debug!("relay flush: set_players_offline count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "player", "op" => "offline")
            .increment(ids.len() as u64);
        if let Err(e) = conn.set_players_offline(ids) {
            warn!("relay: set_players_offline: {e:?}");
        }
    }
}

fn flush_player_renames(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.player_renames.is_empty() {
        let renames = std::mem::take(&mut batches.player_renames);
        debug!("relay flush: rename_players count={}", renames.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "player", "op" => "rename")
            .increment(renames.len() as u64);
        if let Err(e) = conn.rename_players(renames) {
            warn!("relay: rename_players: {e:?}");
        }
    }
}

fn flush_craft_batch(conn: &RelayConnection, batches: &mut Batches) {
    if !batches.recipe_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.recipe_upserts);
        debug!("relay flush: upsert_recipe_meta count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "craft", "op" => "recipe_upsert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_recipe_meta(rows) {
            warn!("relay: upsert_recipe_meta: {e:?}");
        }
    }
    if !batches.recipe_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.recipe_deletes);
        debug!("relay flush: delete_recipe_meta count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "craft", "op" => "recipe_delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_recipe_meta(ids) {
            warn!("relay: delete_recipe_meta: {e:?}");
        }
    }
    if !batches.craft_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.craft_upserts);
        debug!("relay flush: upsert_crafts count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "craft", "op" => "upsert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_crafts(rows) {
            warn!("relay: upsert_crafts: {e:?}");
        }
    }
    if !batches.craft_public_updates.is_empty() {
        let rows = std::mem::take(&mut batches.craft_public_updates);
        debug!("relay flush: toggle_public count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "craft", "op" => "public")
            .increment(rows.len() as u64);
        if let Err(e) = conn.toggle_public(rows) {
            warn!("relay: toggle_public: {e:?}");
        }
    }
    if !batches.craft_progress_deltas.is_empty() {
        let rows = std::mem::take(&mut batches.craft_progress_deltas);
        debug!(
            "relay flush: apply_craft_progress_deltas count={}",
            rows.len()
        );
        counter!("prism_relay_flush_rows_total", "pipeline" => "craft", "op" => "progress")
            .increment(rows.len() as u64);
        if let Err(e) = conn.apply_craft_progress_deltas(rows) {
            warn!("relay: apply_craft_progress_deltas: {e:?}");
        }
    }
    if !batches.craft_expiries.is_empty() {
        let expiries = std::mem::take(&mut batches.craft_expiries);
        debug!(
            "relay flush: schedule_craft_expiry count={}",
            expiries.len()
        );
        counter!("prism_relay_flush_rows_total", "pipeline" => "craft", "op" => "expiry")
            .increment(expiries.len() as u64);
        if let Err(e) = conn.schedule_craft_expiry(expiries) {
            warn!("relay: schedule_craft_expiry: {e:?}");
        }
    }
}

fn flush_claim_batch(conn: &RelayConnection, batches: &mut Batches) {
    // Creates before updates: a same-window field update for a brand-new
    // claim needs the row to already exist, or it silently no-ops.
    if !batches.claim_info_creates.is_empty() {
        let rows = std::mem::take(&mut batches.claim_info_creates);
        debug!("relay flush: upsert_claim_info count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "claim", "op" => "info_create")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_claim_info(rows) {
            warn!("relay: upsert_claim_info: {e:?}");
        }
    }
    // Updates before deletes so a delete in the same window always wins.
    if !batches.claim_info_updates.is_empty() {
        let rows = std::mem::take(&mut batches.claim_info_updates);
        debug!("relay flush: update_claim_info count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "claim", "op" => "info")
            .increment(rows.len() as u64);
        if let Err(e) = conn.update_claim_info(rows) {
            warn!("relay: update_claim_info: {e:?}");
        }
    }
    if !batches.claim_meta_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.claim_meta_upserts);
        debug!("relay flush: upsert_claim_meta count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "claim", "op" => "meta")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_claim_meta(rows) {
            warn!("relay: upsert_claim_meta: {e:?}");
        }
    }
    if !batches.claim_supply_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.claim_supply_upserts);
        debug!("relay flush: upsert_claim_supply count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "claim", "op" => "supply")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_claim_supply(rows) {
            warn!("relay: upsert_claim_supply: {e:?}");
        }
    }
    // Membership before claim deletes: `delete_claims` cascades membership
    // rows by claim, so draining members first keeps the delete authoritative.
    flush_claim_member_batch(conn, batches);
    if !batches.claim_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.claim_deletes);
        debug!("relay flush: delete_claims count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "claim", "op" => "delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_claims(ids) {
            warn!("relay: delete_claims: {e:?}");
        }
    }
}

fn flush_claim_member_batch(conn: &RelayConnection, batches: &mut Batches) {
    // Upserts, then owner updates, then deletes: an owner update re-derives the
    // `owner` flag across a claim's existing membership rows, so it wants any
    // rows added by this same flush to already be in place.
    if !batches.claim_member_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.claim_member_upserts);
        debug!("relay flush: upsert_claim_members count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "claim", "op" => "member_upsert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_claim_members(rows) {
            warn!("relay: upsert_claim_members: {e:?}");
        }
    }
    if !batches.claim_owner_updates.is_empty() {
        let updates = std::mem::take(&mut batches.claim_owner_updates);
        debug!("relay flush: set_claim_owners count={}", updates.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "claim", "op" => "owner_update")
            .increment(updates.len() as u64);
        if let Err(e) = conn.set_claim_owners(updates) {
            warn!("relay: set_claim_owners: {e:?}");
        }
    }
    if !batches.claim_member_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.claim_member_deletes);
        debug!("relay flush: delete_claim_members count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "claim", "op" => "member_delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_claim_members(ids) {
            warn!("relay: delete_claim_members: {e:?}");
        }
    }
}

fn flush_trade_batch(conn: &RelayConnection, batches: &mut Batches) {
    // Upserts, then shop info, then deletes: a shop update wants any order
    // created by this same flush to already exist, and a delete should win.
    if !batches.trade_order_upserts.is_empty() {
        let rows = std::mem::take(&mut batches.trade_order_upserts);
        debug!("relay flush: upsert_trade_orders count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "trade", "op" => "order_upsert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.upsert_trade_orders(rows) {
            warn!("relay: upsert_trade_orders: {e:?}");
        }
    }
    if !batches.shop_claim_updates.is_empty() {
        let updates = std::mem::take(&mut batches.shop_claim_updates);
        debug!("relay flush: set_shop_claims count={}", updates.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "trade", "op" => "shop_claim")
            .increment(updates.len() as u64);
        if let Err(e) = conn.set_shop_claims(updates) {
            warn!("relay: set_shop_claims: {e:?}");
        }
    }
    if !batches.shop_info_changes.is_empty() {
        let mut upserts = Vec::new();
        let mut deletes = Vec::new();
        for (id, change) in batches.shop_info_changes.drain() {
            match change {
                Some(row) => upserts.push(row),
                None => deletes.push(id),
            }
        }
        // Each id appears once, so upserts and deletes are disjoint.
        if !upserts.is_empty() {
            debug!("relay flush: upsert_shop_info count={}", upserts.len());
            counter!("prism_relay_flush_rows_total", "pipeline" => "trade", "op" => "shop_info_upsert")
                .increment(upserts.len() as u64);
            if let Err(e) = conn.upsert_shop_info(upserts) {
                warn!("relay: upsert_shop_info: {e:?}");
            }
        }
        if !deletes.is_empty() {
            debug!("relay flush: delete_shop_info count={}", deletes.len());
            counter!("prism_relay_flush_rows_total", "pipeline" => "trade", "op" => "shop_info_delete")
                .increment(deletes.len() as u64);
            if let Err(e) = conn.delete_shop_info(deletes) {
                warn!("relay: delete_shop_info: {e:?}");
            }
        }
    }
    // After order upserts, so a flag change reaches orders created this flush.
    if !batches.shop_active_changes.is_empty() {
        let updates: Vec<ShopActiveUpdate> = batches
            .shop_active_changes
            .drain()
            .map(|(shop_entity_id, active)| ShopActiveUpdate {
                shop_entity_id,
                active,
            })
            .collect();
        debug!("relay flush: set_shop_active count={}", updates.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "trade", "op" => "shop_active")
            .increment(updates.len() as u64);
        if let Err(e) = conn.set_shop_active(updates) {
            warn!("relay: set_shop_active: {e:?}");
        }
    }
    if !batches.shop_inventory_updates.is_empty() {
        let updates: Vec<ShopInventoryUpdate> = batches
            .shop_inventory_updates
            .drain()
            .map(|(_, u)| u)
            .collect();
        debug!(
            "relay flush: update_shop_inventories count={}",
            updates.len()
        );
        counter!("prism_relay_flush_rows_total", "pipeline" => "trade", "op" => "shop_inventory")
            .increment(updates.len() as u64);
        if let Err(e) = conn.update_shop_inventories(updates) {
            warn!("relay: update_shop_inventories: {e:?}");
        }
    }
    if !batches.trade_order_deletes.is_empty() {
        let ids = std::mem::take(&mut batches.trade_order_deletes);
        debug!("relay flush: delete_trade_orders count={}", ids.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "trade", "op" => "order_delete")
            .increment(ids.len() as u64);
        if let Err(e) = conn.delete_trade_orders(ids) {
            warn!("relay: delete_trade_orders: {e:?}");
        }
    }
    if !batches.trade_event_inserts.is_empty() {
        let rows = std::mem::take(&mut batches.trade_event_inserts);
        debug!("relay flush: insert_trade_events count={}", rows.len());
        counter!("prism_relay_flush_rows_total", "pipeline" => "trade", "op" => "event_insert")
            .increment(rows.len() as u64);
        if let Err(e) = conn.insert_trade_events(rows) {
            warn!("relay: insert_trade_events: {e:?}");
        }
    }
}
