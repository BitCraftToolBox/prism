//! Pipeline-specific transforms: turn a [`RegionUpdate`] into sink messages.
//!
//! During the initial subscription sync (Phase::Syncing) updates flow in as
//! the server sends the initial snapshot rows, but not all pipelines have
//! been applied yet — so the data is incomplete.  We update our join maps!
//! throughout, but defer all relay/history emission until the first
//! Phase::Live update, at which point we emit coherent bulk Replace messages
//! covering everything accumulated so far.

use super::ProcessorHandle;
use super::join::{
    ClaimLocalData, ClaimMemberData, EntityLocation, HerdSyncEntry, JoinState,
    ProgressiveCraftState, ShopInventory, ShopMeta, TradeOrderData, inventory_halves, pocket_row,
};
use crate::history::HistoryMsg;
use crate::relay::{
    ClaimInfoField, ClaimInfoRow, ClaimInfoUpdate, ClaimMemberRow, ClaimMetaRow, ClaimOwnerRow,
    ClaimSupplyRow, CraftContributionDeltaRow, CraftExpiryRow, CraftExpiryStatus,
    CraftPublicUpdateRow, CraftUpdateRow, EnemyRow, GrowthTimerRow, HerdRow, PlayerRow,
    PlayerStateRow, PocketRow, RecipeMetaRow, RelayMsg, ResourceRow, ShopActiveRow, ShopClaimRow,
    ShopInfoRow, ShopInventoryUpdateRow, ShopKind, TradeEventRow, TradeOrderRow,
};
use crate::upstream::{GrowthTimerSubRequest, Phase, RegionUpdate};
use anyhow::Result;
use log::{debug, info, warn};
use metrics::counter;
use std::collections::{HashMap, HashSet};
use upstream_bindings::region::{DbUpdate, InventoryState};
use upstream_bindings::sdk::Timestamp;

const OVERWORLD_DIM: u32 = 1;

/// Max resource entity ids per targeted `resource_growth_timer` subscription
/// request. The sync-phase sweep can match many resources at once, so batches
/// are chunked to keep any single subscription's query list bounded.
const GROWTH_TIMER_SUB_CHUNK: usize = 500;

pub async fn handle(
    state: &mut JoinState,
    msg: RegionUpdate,
    sinks: &ProcessorHandle,
) -> Result<()> {
    let RegionUpdate {
        region_id,
        phase,
        update,
    } = msg;

    // On the first Syncing update for this region (e.g. after a reconnect),
    // wipe stale join state so we start clean.
    if matches!(phase, Phase::Syncing) && !state.regions.contains_key(&region_id) {
        state.reset_region(region_id);
    }

    // Always update join maps regardless of phase.
    update_join_maps(region_id, state.region(region_id), &update);

    // While syncing: update maps but hold all output until first Live update.
    if matches!(phase, Phase::Syncing) {
        return Ok(());
    }

    let region = state.region(region_id);

    // First Live update after syncing → emit bulk Replace for the full
    // accumulated snapshot, then switch to delta mode. Only pipelines this
    // instance actually subscribes to have accumulated real data — an
    // instance running a subset of pipelines (e.g. crafts-only) never
    // received rows for the others, so replacing those tables here would
    // wipe out data owned by other instances sharing the same relay.
    if !region.is_live {
        region.is_live = true;
        let pipelines = &sinks.pipelines;
        let timestamp_micros = Timestamp::now().to_micros_since_unix_epoch();

        let mut relay_msgs = Vec::new();
        let mut history_msgs = Vec::new();
        let mut counts = Vec::new();

        if pipelines.resources {
            let res = region.snapshot_resources(region_id);
            counts.push(format!("resources={}", res.len()));
            relay_msgs.push(RelayMsg::ReplaceResources {
                region_id,
                rows: res,
            });
        }
        if pipelines.growth_timers {
            // Clear stale timers for the region. The timers themselves are not
            // part of the snapshot: they arrive afterwards as live inserts from
            // the targeted `resource_growth_timer` subscriptions requested here
            // for every tagged resource gathered during sync (mirroring the
            // live-spawn path in emit_deltas). Must run before
            // clear_live_caches drops resource_kind.
            relay_msgs.push(RelayMsg::ReplaceGrowthTimers {
                region_id,
                rows: Vec::new(),
            });
            let requested = request_tagged_growth_timers(
                region_id,
                region.resource_kind.iter().map(|(&eid, &rid)| (eid, rid)),
                region,
                sinks,
            );
            counts.push(format!("growth_timer_subs={requested}"));
        }
        if pipelines.enemies {
            let enemy = region.snapshot_enemies(region_id);
            counts.push(format!("enemies={}", enemy.len()));
            relay_msgs.push(RelayMsg::ReplaceEnemies {
                region_id,
                rows: enemy,
            });

            let herds = region.snapshot_herds(region_id);
            counts.push(format!("herds={}", herds.len()));
            relay_msgs.push(RelayMsg::ReplaceHerds {
                region_id,
                rows: herds,
            });
        }
        if pipelines.players {
            let play = region.snapshot_players(region_id);
            let player_states = region.snapshot_player_states(region_id);
            counts.push(format!(
                "players={} player_states={}",
                play.len(),
                player_states.len()
            ));
            relay_msgs.push(RelayMsg::ReplacePlayers {
                region_id,
                rows: play,
            });
            relay_msgs.push(RelayMsg::ReplacePlayerStates {
                region_id,
                rows: player_states,
            });
        }
        if pipelines.crafts {
            let recipe_rows = region.snapshot_recipe_meta();
            let crafts = region.snapshot_crafts(region_id, timestamp_micros);
            counts.push(format!(
                "recipes={} crafts={}",
                recipe_rows.len(),
                crafts.len()
            ));
            let craft_ids: Vec<u64> = crafts.iter().map(|c| c.entity_id).collect();
            history_msgs.push(HistoryMsg::UpsertRecipeMeta(recipe_rows.clone()));
            history_msgs.push(HistoryMsg::UpsertCrafts(crafts.clone()));
            relay_msgs.push(RelayMsg::ReplaceCrafts {
                region_id,
                recipe_rows,
                rows: crafts,
            });
            // This snapshot is the full accurate upstream state for the
            // region, so expire anything the relay still thinks is `Active`
            // that isn't in it — covers deletes prism missed while offline.
            relay_msgs.push(RelayMsg::ReconcileCrafts {
                region_id,
                craft_ids,
            });
        }
        if pipelines.claims {
            let claim_meta = region.snapshot_claim_meta(region_id);
            let claim_info = region.snapshot_claim_info(region_id);
            let claim_supply = region.snapshot_claim_supply(region_id);
            let claim_members = region.snapshot_claim_members(region_id);
            counts.push(format!(
                "claims={} claim_members={}",
                claim_meta.len(),
                claim_members.len()
            ));
            relay_msgs.push(RelayMsg::ReplaceClaims {
                region_id,
                meta_rows: claim_meta,
                info_rows: claim_info,
                supply_rows: claim_supply,
            });
            relay_msgs.push(RelayMsg::ReplaceClaimMembers {
                region_id,
                rows: claim_members,
            });
        }
        if pipelines.trades {
            let orders = region.snapshot_trade_orders(region_id);
            // Sales that landed while subscriptions were still being applied.
            let events = std::mem::take(&mut region.trade_events);
            counts.push(format!(
                "trade_orders={} trade_events={}",
                orders.len(),
                events.len()
            ));
            relay_msgs.push(RelayMsg::ReplaceTradeOrders {
                region_id,
                rows: orders,
            });
            let shops = region.snapshot_shop_info(region_id);
            let inventories = region.snapshot_shop_inventories(region_id);
            counts.push(format!(
                "shop_info={} shop_inventories={}",
                shops.len(),
                inventories.len()
            ));
            relay_msgs.push(RelayMsg::ReplaceShopInfo {
                region_id,
                rows: shops,
            });
            relay_msgs.push(RelayMsg::ReplaceShopInventories {
                region_id,
                rows: inventories,
            });
            if !events.is_empty() {
                relay_msgs.push(RelayMsg::InsertTradeEvents(events));
            }
        }
        // Nothing to replace for regions: the row is keyed by region id and
        // this task owns exactly one, so an upsert is already a full replace.
        // `region_info_dirty` stays false if no region rows ever arrived, in
        // which case there is nothing worth publishing.
        if pipelines.regions && std::mem::take(&mut region.region_info_dirty) {
            counts.push("regions=1".to_string());
            if region.region_info.name.is_empty() {
                warn!("[{region_id}] no world_region_name_state row arrived");
            }
            relay_msgs.push(RelayMsg::UpsertRegions(vec![region.region_info.clone()]));
        }

        info!(
            "initial snapshot ready — emitting bulk replace: region_id={} {}",
            region_id,
            counts.join(" "),
        );
        send_relay(&sinks.relay_tx, relay_msgs.into_iter());
        send_history(&sinks.history_tx, history_msgs.into_iter());
        // We still skip initial player-location samples because initial
        // subscription rows can be stale (e.g. offline player locations).
        // Craft/recipe state is mirrored above from the initial snapshot.

        // The snapshot is done; all sync-phase caches are no longer needed.
        // clear_live_caches seeds player_entity_ids and drops the rest.
        region.clear_live_caches();

        // The snapshot already covered this batch's state; nothing more to emit.
        return Ok(());
    }

    // Regions: `update_join_maps` already folded this batch into the projected
    // row and flagged it if anything changed. Whole rows are sent — the table
    // holds ~25 near-static rows world-wide, so targeted field updates would
    // buy nothing.
    if sinks.pipelines.regions && std::mem::take(&mut region.region_info_dirty) {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertRegions(vec![region.region_info.clone()])),
        );
    }

    // Normal delta mode: emit incremental upserts/deletes derived from this batch.
    emit_deltas(region_id, &update, region, sinks);
    Ok(())
}

// ---------------------------------------------------------------------------
// Join-map updates (always run, regardless of phase)
// ---------------------------------------------------------------------------

fn update_join_maps(region_id: u8, region: &mut super::join::RegionJoinState, update: &DbUpdate) {
    let live = region.is_live;

    // A claim_state delete that is not immediately reinserted purges every
    // sync-phase claim cache. In live phase these caches are already empty
    // (dropped by clear_live_caches), so this is a harmless no-op.
    for e in &update.claim_state.deletes {
        let eid = e.row.entity_id;
        if !update
            .claim_state
            .inserts
            .iter()
            .any(|i| i.row.entity_id == eid)
        {
            region.claim_names.remove(&eid);
            region.claim_research.remove(&eid);
            region.claim_banks.remove(&eid);
            region.claim_marketplaces.remove(&eid);
            region.claim_waystones.remove(&eid);
            region.claim_local.remove(&eid);
            region.claim_owners.remove(&eid);
            region.claim_members.retain(|_, m| m.claim_entity_id != eid);
        }
    }

    // claim entity_id -> owner player entity_id. Maintained in both phases (the
    // delete side is handled above): the live phase reads it to stamp the
    // derived `ClaimMember::owner` flag onto membership rows as members join or
    // their permissions change.
    for e in &update.claim_state.inserts {
        region
            .claim_owners
            .insert(e.row.entity_id, e.row.owner_player_entity_id);
    }

    update_region_info(region_id, region, update);

    // Shop info (building nicknames, deployable claim/nickname). Maintained in
    // both phases: the live phase joins it onto new trade orders and diffs it to
    // detect shop renames / claim changes. (Building claims come from
    // `building_claim_map`, maintained below.)
    for e in &update.building_nickname_state.deletes {
        region.building_nicknames.remove(&e.row.entity_id);
    }
    for e in &update.building_nickname_state.inserts {
        region
            .building_nicknames
            .insert(e.row.entity_id, e.row.nickname.clone());
    }
    for e in &update.deployable_state_v_2.deletes {
        region.deployable_shops.remove(&e.row.entity_id);
    }
    for e in &update.deployable_state_v_2.inserts {
        region.deployable_shops.insert(
            e.row.entity_id,
            ShopMeta {
                claim_entity_id: e.row.claim_entity_id,
                nickname: e.row.nickname.clone(),
                owner_id: e.row.owner_id,
                kind: ShopKind::TraderStand(e.row.deployable_description_id),
            },
        );
    }

    // Shops in the world (`barter_stall_state`). Maintained in both phases: the
    // live phase flags new orders from it and gates shop_info rows on it.
    for e in &update.barter_stall_state.deletes {
        region.barter_stalls.remove(&e.row.entity_id);
    }
    for e in &update.barter_stall_state.inserts {
        region.barter_stalls.insert(e.row.entity_id);
    }

    // resource_desc id → tag. Maintained in both phases: it arrives during the
    // sync phase (GrowthTimers pipeline) but is read in the live phase to
    // classify newly-inserted resources for targeted growth-timer subs.
    for e in &update.resource_desc.deletes {
        region.resource_desc_tags.remove(&e.row.id);
    }
    for e in &update.resource_desc.inserts {
        region
            .resource_desc_tags
            .insert(e.row.id, e.row.tag.clone());
    }

    // enemy_ai_params_desc id → enemy_type. Maintained in both phases: read
    // during sync to resolve the initial herd snapshot, and kept up to date
    // in the live phase so herd deltas can always resolve a type.
    for e in &update.enemy_ai_params_desc.deletes {
        region.enemy_ai_type_map.remove(&e.row.id);
    }
    for e in &update.enemy_ai_params_desc.inserts {
        region
            .enemy_ai_type_map
            .insert(e.row.id, e.row.enemy_type as i32);
    }

    if !live {
        // Claim auxiliary-building/research/name caches are only needed to
        // build the initial coherent ClaimInfo snapshot at the sync→live
        // transition; live-phase changes are emitted as targeted field
        // updates derived directly from the update batch (see emit_deltas).
        for e in &update.claim_state.inserts {
            region
                .claim_names
                .insert(e.row.entity_id, e.row.name.clone());
        }
        for e in &update.claim_member_state.deletes {
            region.claim_members.remove(&e.row.entity_id);
        }
        for e in &update.claim_member_state.inserts {
            region
                .claim_members
                .insert(e.row.entity_id, ClaimMemberData::from_row(&e.row));
        }
        for e in &update.claim_tech_state.deletes {
            region.claim_research.remove(&e.row.entity_id);
        }
        for e in &update.claim_tech_state.inserts {
            region
                .claim_research
                .insert(e.row.entity_id, e.row.learned.clone());
        }
        for e in &update.bank_state.deletes {
            region.claim_banks.remove(&e.row.claim_entity_id);
        }
        for e in &update.bank_state.inserts {
            region.claim_banks.insert(e.row.claim_entity_id);
        }
        for e in &update.marketplace_state.deletes {
            region.claim_marketplaces.remove(&e.row.claim_entity_id);
        }
        for e in &update.marketplace_state.inserts {
            region.claim_marketplaces.insert(e.row.claim_entity_id);
        }
        for e in &update.waystone_state.deletes {
            region.claim_waystones.remove(&e.row.claim_entity_id);
        }
        for e in &update.waystone_state.inserts {
            region.claim_waystones.insert(e.row.claim_entity_id);
        }
        for e in &update.building_state.deletes {
            region.building_claim_map.remove(&e.row.entity_id);
            region.building_desc_ids.remove(&e.row.entity_id);
        }
        for e in &update.building_state.inserts {
            region
                .building_claim_map
                .insert(e.row.entity_id, e.row.claim_entity_id);
            region
                .building_desc_ids
                .insert(e.row.entity_id, e.row.building_description_id);
        }
        for e in &update.crafting_recipe_desc.deletes {
            region.recipe_map.remove(&e.row.id);
        }
        for e in &update.crafting_recipe_desc.inserts {
            region.recipe_map.insert(e.row.id, e.row.clone());
        }
        for e in &update.public_progressive_action_state.deletes {
            region.public_craft_ids.remove(&e.row.entity_id);
        }
        for e in &update.public_progressive_action_state.inserts {
            region.public_craft_ids.insert(e.row.entity_id);
        }
        for e in &update.progressive_action_state.deletes {
            region.progressive_crafts.remove(&e.row.entity_id);
        }
        for e in &update.progressive_action_state.inserts {
            region.progressive_crafts.insert(
                e.row.entity_id,
                ProgressiveCraftState {
                    entity_id: e.row.entity_id,
                    building_entity_id: e.row.building_entity_id,
                    progress: e.row.progress,
                    recipe_id: e.row.recipe_id,
                    craft_count: e.row.craft_count,
                    owner_entity_id: e.row.owner_entity_id,
                },
            );
        }

        // Shop inventories are cached for the initial combined snapshot.
        for e in &update.inventory_state.deletes {
            region.shop_inventories.remove(&e.row.entity_id);
        }
        for e in &update.inventory_state.inserts {
            region
                .shop_inventories
                .insert(e.row.entity_id, ShopInventory::from_row(&e.row));
        }

        // Trades: orders are cached for the initial snapshot (traveler orders are
        // skipped). Events have no initial rows, so anything here happened during
        // sync and is held until the snapshot is emitted.
        for e in &update.trade_order_state.deletes {
            region.trade_orders.remove(&e.row.entity_id);
        }
        for e in &update.trade_order_state.inserts {
            if let Some(order) = TradeOrderData::from_row(&e.row) {
                region.trade_orders.insert(e.row.entity_id, order);
            }
        }
        region.trade_events.extend(
            update
                .barter_stall_inventory_event
                .inserts
                .iter()
                .filter_map(|e| TradeEventRow::from_upstream(region_id, &e.row)),
        );

        // Claim local state drives ClaimMeta + ClaimSupply snapshots. Only
        // needed in the sync phase; live-phase rows are derived from the batch.
        for e in &update.claim_local_state.deletes {
            region.claim_local.remove(&e.row.entity_id);
        }
        for e in &update.claim_local_state.inserts {
            region
                .claim_local
                .insert(e.row.entity_id, ClaimLocalData::from_row(&e.row));
        }

        // Resources: location_state for coordinates, resource_state for kind.
        for e in &update.resource_state.deletes {
            region.resource_kind.remove(&e.row.entity_id);
        }
        for e in &update.location_state.deletes {
            region.last_location.remove(&e.row.entity_id);
        }
        for e in &update.resource_state.inserts {
            region
                .resource_kind
                .insert(e.row.entity_id, e.row.resource_id);
        }

        // Herds: herd_state for kind (ai params id + crumb-trail linkage),
        // location_state (below) for coordinates — herds are static spawners
        // rather than mobile entities.
        for e in &update.herd_state.deletes {
            region.herd_kind.remove(&e.row.entity_id);
        }
        for e in &update.herd_state.inserts {
            region.herd_kind.insert(
                e.row.entity_id,
                HerdSyncEntry {
                    enemy_ai_params_desc_id: e.row.enemy_ai_params_desc_id,
                    crumb_trail_entity_id: e.row.crumb_trail_entity_id,
                },
            );
        }

        // The resources pipeline subscribes *all* location_state rows of a
        // chunk (a server-side join was too slow), so the join happens here:
        // keep only locations of entities we know to be resources or herds.
        // The matching resource_state/herd_state rows arrive in the same update
        // (one subscription, one message) and were recorded just above.
        for e in &update.location_state.inserts {
            let eid = e.row.entity_id;
            if region.resource_kind.contains_key(&eid) || region.herd_kind.contains_key(&eid) {
                region.last_location.insert(
                    eid,
                    EntityLocation {
                        x: e.row.x,
                        z: e.row.z,
                        dimension: e.row.dimension,
                    },
                );
            }
        }

        // Enemies: enemy_state for kind, mobile_entity_state for location.
        for e in &update.enemy_state.deletes {
            region.enemy_kind.remove(&e.row.entity_id);
        }
        for e in &update.enemy_state.inserts {
            region
                .enemy_kind
                .insert(e.row.entity_id, e.row.enemy_type as i32);
        }

        // Players: player_username_state for membership/username,
        //          signed_in_player_state for online status.
        for e in &update.player_username_state.deletes {
            region.player_username.remove(&e.row.entity_id);
            region.player_signed_in.remove(&e.row.entity_id);
            region.last_location.remove(&e.row.entity_id);
        }
        for e in &update.player_username_state.inserts {
            region
                .player_username
                .insert(e.row.entity_id, e.row.username.clone());
        }
        for e in &update.signed_in_player_state.deletes {
            region.player_signed_in.remove(&e.row.entity_id);
        }
        for e in &update.signed_in_player_state.inserts {
            region.player_signed_in.insert(e.row.entity_id);
        }

        // Mobile entity state provides locations for both enemies and players.
        for e in &update.mobile_entity_state.inserts {
            region.last_location.insert(
                e.row.entity_id,
                EntityLocation {
                    x: e.row.location_x,
                    z: e.row.location_z,
                    dimension: e.row.dimension,
                },
            );
        }
    } else {
        for e in &update.building_state.deletes {
            region.building_claim_map.remove(&e.row.entity_id);
            region.building_desc_ids.remove(&e.row.entity_id);
        }
        for e in &update.building_state.inserts {
            region
                .building_claim_map
                .insert(e.row.entity_id, e.row.claim_entity_id);
            region
                .building_desc_ids
                .insert(e.row.entity_id, e.row.building_description_id);
        }

        // Live phase: only maintain player_entity_ids for history routing.
        for e in &update.player_username_state.inserts {
            region.player_entity_ids.insert(e.row.entity_id);
        }
        for e in &update.player_username_state.deletes {
            region.player_entity_ids.remove(&e.row.entity_id);
        }
    }
}

/// Fold this batch's rows from the three upstream region tables into the
/// region's projected `region` row, flagging it dirty if anything changed.
/// Runs in both phases (see [`super::join::RegionJoinState::region_info`]).
///
/// The two `world_region_*` tables are singletons describing the region this
/// connection is attached to, and their `id` column is not the region id (it is
/// there for the global module's copy, and reads 0 here), so their sole row is
/// taken as-is and `id` comes from config. `region_control_info` is different:
/// it carries a row per *active* region — a region needs to know where it may
/// send players — so only this region's row is folded in.
///
/// Deletes are handled manually as removed regions require infrastructure changes anyway.
fn update_region_info(region_id: u8, region: &mut super::join::RegionJoinState, update: &DbUpdate) {
    fn set<T: PartialEq>(dst: &mut T, src: T, dirty: &mut bool) {
        if *dst != src {
            *dst = src;
            *dirty = true;
        }
    }

    let info = &mut region.region_info;
    let dirty = &mut region.region_info_dirty;

    for e in &update.world_region_name_state.inserts {
        info.id = region_id;
        set(&mut info.name, e.row.player_facing_name.clone(), dirty);
    }
    for e in &update.world_region_state.inserts {
        info.id = region_id;
        set(&mut info.min_chunk_x, e.row.region_min_chunk_x, dirty);
        set(&mut info.min_chunk_z, e.row.region_min_chunk_z, dirty);
        set(&mut info.width_chunks, e.row.region_width_chunks, dirty);
        set(&mut info.height_chunks, e.row.region_height_chunks, dirty);
    }
    for e in &update.region_control_info.inserts {
        if e.row.region_id != region_id {
            continue;
        }
        info.id = region_id;
        set(&mut info.initialized, e.row.initialized, dirty);
        set(&mut info.allow_players, e.row.allow_players, dirty);
        set(
            &mut info.allow_player_spawns,
            e.row.allow_player_spawns,
            dirty,
        );
    }
}

// ---------------------------------------------------------------------------
// Delta emission (Live phase only)
// ---------------------------------------------------------------------------

/// Records message- and row-level counters for one table's slice of a Live
/// delta batch. A no-op if the table has no inserts/deletes this batch.
fn record_table_counts(region: &str, table: &'static str, inserts: usize, deletes: usize) {
    if inserts == 0 && deletes == 0 {
        return;
    }
    counter!("prism_upstream_table_messages_total", "region" => region.to_string(), "table" => table)
        .increment(1);
    if inserts > 0 {
        counter!(
            "prism_upstream_table_rows_total",
            "region" => region.to_string(), "table" => table, "operation" => "insert"
        )
        .increment(inserts as u64);
    }
    if deletes > 0 {
        counter!(
            "prism_upstream_table_rows_total",
            "region" => region.to_string(), "table" => table, "operation" => "delete"
        )
        .increment(deletes as u64);
    }
}

/// Emits message/row counters for every table this pipeline consumes from a
/// Live-phase delta batch (see [`update_join_maps`] and [`emit_deltas`]).
macro_rules! record_all_table_counts {
    ($region_id:expr, $update:expr, [$($table:ident),+ $(,)?]) => {{
        let region = $region_id.to_string();
        $(
            record_table_counts(
                &region,
                stringify!($table),
                $update.$table.inserts.len(),
                $update.$table.deletes.len(),
            );
        )+
    }};
}

fn emit_deltas(
    region_id: u8,
    update: &DbUpdate,
    region: &super::join::RegionJoinState,
    sinks: &ProcessorHandle,
) {
    record_all_table_counts!(
        region_id,
        update,
        [
            resource_state,
            location_state,
            resource_growth_timer,
            mobile_entity_state,
            enemy_state,
            herd_state,
            enemy_ai_params_desc,
            player_username_state,
            signed_in_player_state,
            crafting_recipe_desc,
            public_progressive_action_state,
            progressive_action_state,
            claim_state,
            claim_local_state,
            claim_tech_state,
            claim_member_state,
            bank_state,
            marketplace_state,
            waystone_state,
            building_state,
            user_state,
            world_region_name_state,
            world_region_state,
            region_control_info,
            trade_order_state,
            barter_stall_inventory_event,
            building_nickname_state,
            deployable_state_v_2,
            inventory_state,
            barter_stall_state,
        ]
    );

    let mut resource_upserts: Vec<ResourceRow> = Vec::new();
    let mut resource_deletes: Vec<u64> = Vec::new();
    let mut enemy_upserts: Vec<EnemyRow> = Vec::new();
    let mut enemy_deletes: Vec<u64> = Vec::new();
    let mut herd_upserts: Vec<HerdRow> = Vec::new();
    let mut herd_deletes: Vec<u64> = Vec::new();
    let mut growth_timer_upserts: Vec<GrowthTimerRow> = Vec::new();
    let mut player_upserts: Vec<PlayerRow> = Vec::new();
    let mut player_state_upserts: Vec<PlayerStateRow> = Vec::new();
    let mut mobile_moves: Vec<crate::relay::MobileMoveRow> = Vec::new();
    let mut player_online_ids: Vec<u64> = Vec::new();
    let mut player_offline_ids: Vec<u64> = Vec::new();
    let mut player_renames: Vec<crate::relay::PlayerRenameRow> = Vec::new();
    let mut recipe_upserts: Vec<RecipeMetaRow> = Vec::new();
    let mut recipe_deletes: Vec<i32> = Vec::new();
    let mut craft_upserts: Vec<CraftUpdateRow> = Vec::new();
    let mut craft_public_updates: Vec<CraftPublicUpdateRow> = Vec::new();
    let mut craft_progress_deltas: Vec<CraftContributionDeltaRow> = Vec::new();
    let mut craft_expiries: Vec<CraftExpiryRow> = Vec::new();
    let mut claim_meta_upserts: Vec<ClaimMetaRow> = Vec::new();
    let mut claim_supply_upserts: Vec<ClaimSupplyRow> = Vec::new();
    let mut claim_info_creates: Vec<ClaimInfoRow> = Vec::new();
    let mut claim_info_updates: Vec<ClaimInfoUpdate> = Vec::new();
    let mut claim_deletes: Vec<u64> = Vec::new();
    let mut claim_member_upserts: Vec<ClaimMemberRow> = Vec::new();
    let mut claim_member_deletes: Vec<u64> = Vec::new();
    let mut claim_owner_updates: Vec<ClaimOwnerRow> = Vec::new();
    let mut trade_order_upserts: Vec<TradeOrderRow> = Vec::new();
    let mut trade_order_deletes: Vec<u64> = Vec::new();
    let mut shop_claim_updates: Vec<ShopClaimRow> = Vec::new();
    let mut shop_info_upserts: Vec<ShopInfoRow> = Vec::new();
    let mut shop_info_deletes: Vec<u64> = Vec::new();
    let mut shop_active_updates: Vec<ShopActiveRow> = Vec::new();
    let mut shop_inventory_updates: Vec<ShopInventoryUpdateRow> = Vec::new();
    let mut trade_event_inserts: Vec<TradeEventRow> = Vec::new();
    let mut history_msgs: Vec<HistoryMsg> = Vec::new();

    // Resource deletes.
    for e in &update.resource_state.deletes {
        resource_deletes.push(e.row.entity_id);
    }

    // Resource inserts: only when both resource_state and location_state arrive
    // in the same update (guaranteed by transaction boundaries).
    for e in &update.resource_state.inserts {
        if let Some(loc) = update
            .location_state
            .inserts
            .iter()
            .find(|l| l.row.entity_id == e.row.entity_id)
            && loc.row.dimension == OVERWORLD_DIM
        {
            resource_upserts.push(ResourceRow {
                entity_id: e.row.entity_id,
                resource_id: e.row.resource_id,
                region_id,
                x: loc.row.x,
                z: loc.row.z,
            });
        }
    }

    // Growth timers are keyed by resource entity_id and are insert-only here.
    // Deletes are intentionally omitted: resource deletes clear linked timers.
    // resource_growth_timer rows arrive from the targeted subscriptions opened
    // for tagged resources (sync-phase sweep and newly-inserted resources). We
    // expect Time-variant schedules — Interval schedules are not real growth end-times and
    // are skipped.
    for e in &update.resource_growth_timer.inserts {
        if let upstream_bindings::sdk::ScheduleAt::Time(ts) = &e.row.scheduled_at {
            growth_timer_upserts.push(GrowthTimerRow {
                entity_id: e.row.entity_id,
                end_timestamp_micros: ts.to_micros_since_unix_epoch(),
            });
        }
    }

    // Newly-inserted resources whose tag is configured for growth timers get a targeted resource_growth_timer subscription on the upstream
    // connection (see upstream::connection::subscribe_growth_timers). The rows
    // that subscription yields flow back through this same function above.
    request_tagged_growth_timers(
        region_id,
        update
            .resource_state
            .inserts
            .iter()
            .map(|e| (e.row.entity_id, e.row.resource_id)),
        region,
        sinks,
    );

    // Mobile entity updates.
    // SpacetimeDB transactional guarantees:
    //   - New enemy spawn: enemy_state.inserts + mobile_entity_state.inserts in same tx
    //   - New player arrival: player_username_state.inserts + signed_in_player_state.inserts
    //     + mobile_entity_state.inserts in same tx
    //   - Existing entity movement: only mobile_entity_state.inserts (no accompanying kind event)
    for e in &update.mobile_entity_state.inserts {
        if e.row.dimension != OVERWORLD_DIM {
            continue;
        }
        let eid = e.row.entity_id;
        let x = e.row.location_x;
        let z = e.row.location_z;

        if let Some(enemy_ins) = update
            .enemy_state
            .inserts
            .iter()
            .find(|ei| ei.row.entity_id == eid)
        {
            // New enemy spawn: we have the type from the same-batch enemy_state insert.
            enemy_upserts.push(EnemyRow {
                entity_id: eid,
                enemy_type: enemy_ins.row.enemy_type as i32,
                region_id,
                x,
                z,
            });
        } else if update
            .player_username_state
            .inserts
            .iter()
            .any(|pi| pi.row.entity_id == eid)
        {
            // New player arrival: location row only (state row is emitted below).
            player_upserts.push(PlayerRow {
                entity_id: eid,
                region_id,
                x,
                z,
            });
            history_msgs.push(HistoryMsg::PlayerLocation {
                entity_id: eid,
                timestamp: e.row.timestamp,
                x,
                z,
            });
        } else {
            // Existing entity movement — relay module resolves player vs enemy.
            mobile_moves.push(crate::relay::MobileMoveRow {
                entity_id: eid,
                region_id,
                x,
                z,
            });
            if region.player_entity_ids.contains(&eid) {
                // Dedup: skip if same large hex tile as deleted row.
                if let Some(prev) = update
                    .mobile_entity_state
                    .deletes
                    .iter()
                    .find(|ei| ei.row.entity_id == eid)
                    && prev.row.location_x / 3000 == e.row.location_x / 3000
                    && prev.row.location_z / 3000 == e.row.location_z / 3000
                {
                    continue;
                }
                history_msgs.push(HistoryMsg::PlayerLocation {
                    entity_id: eid,
                    timestamp: e.row.timestamp,
                    x: x / 3000,
                    z: z / 3000,
                });
            }
        }
    }

    // Enemy deletes come from enemy_state.
    for e in &update.enemy_state.deletes {
        enemy_deletes.push(e.row.entity_id);
    }

    // Herds are static spawners whose projected fields never change once
    // live: a herd_state delete without a matching insert is a genuine
    // removal; a delete+insert pair for the same entity is population/
    // eagerness/variance churn on fields we don't project, so it's ignored.
    for e in &update.herd_state.deletes {
        let eid = e.row.entity_id;
        if update
            .herd_state
            .inserts
            .iter()
            .any(|i| i.row.entity_id == eid)
        {
            continue;
        }
        herd_deletes.push(eid);
    }
    for e in &update.herd_state.inserts {
        let eid = e.row.entity_id;
        let ai_desc_id = e.row.enemy_ai_params_desc_id;
        let crumb_trail = e.row.crumb_trail_entity_id;

        // Only brand-new spawns are handled here — an insert with a matching
        // same-batch delete is an in-place update, ignored above.
        if update
            .herd_state
            .deletes
            .iter()
            .any(|d| d.row.entity_id == eid)
        {
            continue;
        }

        // Needs a same-batch location_state insert (transactional guarantee,
        // mirroring the resource-insert path). enemy_ai_type_map is kept up
        // to date in both phases specifically so a newly-inserted herd of a
        // type added by a game update can still resolve here.
        if crumb_trail > 0 || ai_desc_id == 0 {
            continue;
        }
        let Some(enemy_type) = region
            .enemy_ai_type_map
            .get(&ai_desc_id)
            .copied()
            .filter(|&t| t != 0)
        else {
            continue;
        };
        let Some(loc) = update
            .location_state
            .inserts
            .iter()
            .find(|l| l.row.entity_id == eid)
        else {
            continue;
        };
        if loc.row.dimension != OVERWORLD_DIM {
            continue;
        }
        herd_upserts.push(HerdRow {
            entity_id: eid,
            enemy_type,
            enemy_params_ai_desc_id: ai_desc_id,
            region_id,
            x: loc.row.x,
            z: loc.row.z,
        });
    }

    // Player username events.
    //
    // Arrivals (entity not yet in player_entity_ids — update_join_maps already
    // inserted it so we re-check via the update batch rather than the set):
    //   emit UpsertPlayerState; online derived from same-batch signed_in inserts
    //   (guaranteed present if the player is currently online by game invariants).
    //
    // Renames (entity already known — update_join_maps inserted the new name
    //   before clear_live_caches ran so player_entity_ids was seeded with this id):
    //   emit RenamePlayers; no online-state change.
    //
    // Deletes → NO-OP: we don't emit DeletePlayer/DeletePlayerState in live mode
    //   to avoid racing with the receiving region on a transfer.  Stale data at
    //   last-known location/state is acceptable until the next bulk replace.
    for e in &update.player_username_state.inserts {
        let eid = e.row.entity_id;
        // Was this entity already in our set before this batch?
        // update_join_maps added it just now, so check if the pre-batch set
        // contained it by seeing if there's also a delete in this same batch
        // for the same entity_id (delete+insert == rename; insert-only == arrival).
        let is_rename = update
            .player_username_state
            .deletes
            .iter()
            .any(|d| d.row.entity_id == eid);
        if is_rename {
            player_renames.push(crate::relay::PlayerRenameRow {
                entity_id: eid,
                name: e.row.username.clone(),
            });
        } else {
            // New arrival: online iff signed_in_player_state.inserts contains this entity.
            let online = update
                .signed_in_player_state
                .inserts
                .iter()
                .any(|si| si.row.entity_id == eid);
            player_state_upserts.push(PlayerStateRow {
                entity_id: eid,
                region_id,
                online,
                name: e.row.username.clone(),
            });
        }
    }

    // Sign-in / sign-out: targeted online-field updates; no username lookup needed.
    for e in &update.signed_in_player_state.deletes {
        player_offline_ids.push(e.row.entity_id);
    }
    for e in &update.signed_in_player_state.inserts {
        player_online_ids.push(e.row.entity_id);
    }

    // Recipe metadata mirroring.
    for e in &update.crafting_recipe_desc.deletes {
        if !update
            .crafting_recipe_desc
            .inserts
            .iter()
            .any(|ins| ins.row.id == e.row.id)
        {
            recipe_deletes.push(e.row.id);
        }
    }
    for e in &update.crafting_recipe_desc.inserts {
        recipe_upserts.push(RecipeMetaRow {
            id: e.row.id,
            effort_required: e.row.actions_required,
            skill_id: e
                .row
                .level_requirements
                .first()
                .map(|r| r.skill_id)
                .unwrap_or(0),
            exp_per_progress: e
                .row
                .experience_per_progress
                .first()
                .map(|e| e.quantity)
                .unwrap_or(0f32),
            level_required: e
                .row
                .level_requirements
                .first()
                .map(|r| r.level)
                .unwrap_or(0),
        });
    }

    // Public toggles without a corresponding progressive_action_state change.
    for e in &update.public_progressive_action_state.inserts {
        let eid = e.row.entity_id;
        let has_progressive_change = has_progressive_action_state_change(update, eid);
        if !has_progressive_change {
            craft_public_updates.push(CraftPublicUpdateRow {
                craft_id: eid,
                public: true,
            });
        }
    }
    for e in &update.public_progressive_action_state.deletes {
        let eid = e.row.entity_id;
        let has_progressive_change = has_progressive_action_state_change(update, eid);
        if !has_progressive_change {
            craft_public_updates.push(CraftPublicUpdateRow {
                craft_id: eid,
                public: false,
            });
        }
    }

    // Progressive action deltas drive craft lifecycle + contribution accounting.
    for e in &update.progressive_action_state.inserts {
        let update_timestamp_micros = Timestamp::now().to_micros_since_unix_epoch();
        let craft_id = e.row.entity_id;
        if let Some(prev) = update
            .progressive_action_state
            .deletes
            .iter()
            .find(|del| del.row.entity_id == craft_id)
        {
            let delta = e.row.progress - prev.row.progress;
            if delta != 0
                && let Some(player_id) = update
                    .craft_event
                    .inserts
                    .iter()
                    .find(|ev| ev.row.target_entity_id == craft_id)
                    .map(|ev| ev.row.actor_entity_id)
            {
                craft_progress_deltas.push(CraftContributionDeltaRow {
                    craft_id,
                    player_id,
                    progress_delta: delta,
                    progress_total: e.row.progress,
                    last_seen_micros: update_timestamp_micros,
                });
            }
        } else {
            let public = update
                .public_progressive_action_state
                .inserts
                .iter()
                .any(|pub_row| pub_row.row.entity_id == craft_id);
            craft_upserts.push(CraftUpdateRow {
                entity_id: craft_id,
                owner_entity_id: e.row.owner_entity_id,
                claim_entity_id: region
                    .building_claim_map
                    .get(&e.row.building_entity_id)
                    .copied()
                    .unwrap_or(0),
                building_entity_id: e.row.building_entity_id,
                first_seen_micros: update_timestamp_micros,
                recipe_id: e.row.recipe_id,
                count: e.row.craft_count,
                region_id,
                public,
                progress: e.row.progress,
                last_seen_micros: update_timestamp_micros,
                building_desc_id: region
                    .building_desc_ids
                    .get(&e.row.building_entity_id)
                    .copied()
                    .unwrap_or(0),
            });
        }
    }
    for e in &update.progressive_action_state.deletes {
        if !update
            .progressive_action_state
            .inserts
            .iter()
            .any(|ins| ins.row.entity_id == e.row.entity_id)
        {
            craft_expiries.push(CraftExpiryRow {
                craft_id: e.row.entity_id,
                status: CraftExpiryStatus::Removed,
            });
        }
    }

    // Claim deletions: a claim_state delete without a matching insert means the
    // claim is gone — drop it from all three relay tables. Compute this first
    // so supply/info upserts can skip claims that are being deleted.
    for e in &update.claim_state.deletes {
        if !update
            .claim_state
            .inserts
            .iter()
            .any(|ins| ins.row.entity_id == e.row.entity_id)
        {
            claim_deletes.push(e.row.entity_id);
        }
    }
    let claim_delete_set: HashSet<u64> = claim_deletes.iter().copied().collect();

    // ClaimSupply upserts. `claim_local_state` is one of the hottest tables in
    // the game because `xp_gained_since_last_coin_minting` changes constantly.
    // ClaimLocalData deliberately omits that field, so an update whose tracked
    // fields are unchanged compares equal and is short-circuited here.
    for e in &update.claim_local_state.inserts {
        let eid = e.row.entity_id;
        if claim_delete_set.contains(&eid) {
            continue;
        }
        let new = ClaimLocalData::from_row(&e.row);
        if let Some(prev) = update
            .claim_local_state
            .deletes
            .iter()
            .find(|d| d.row.entity_id == eid)
            && ClaimLocalData::from_row(&prev.row) == new
        {
            // Update touched only untracked fields (e.g. xp) — ignore.
            continue;
        }
        claim_meta_upserts.push(ClaimMetaRow {
            entity_id: eid,
            region_id,
            x: new.x,
            z: new.z,
            building_desc_id: new.building_desc_id,
        });
        claim_supply_upserts.push(ClaimSupplyRow {
            entity_id: eid,
            region_id,
            supplies: new.supplies,
            num_tiles: new.num_tiles,
            num_tile_neighbors: new.num_tile_neighbors,
            building_maintenance: new.building_maintenance,
        });
    }

    // ClaimInfo field updates: each changed name/aux-building/research field
    // is sent as a targeted partial update — no full-row cache needed. Within
    // a single batch an insert always wins over a delete for the same claim,
    // mirroring the delete-then-insert ordering update_join_maps used to
    // apply to the (now sync-only) caches.
    for e in &update.claim_state.inserts {
        let eid = e.row.entity_id;
        if claim_delete_set.contains(&eid) {
            continue;
        }
        let existing_delete = update
            .claim_state
            .deletes
            .iter()
            .find(|d| d.row.entity_id == eid);
        match existing_delete {
            None => {
                // Brand-new claim (no matching same-batch delete): the relay
                // has never seen this entity_id, so a targeted field update
                // would silently no-op (see update_claim_info). Create the
                // full row instead; bank/marketplace/waystone/research start
                // empty and get filled in by their own tables' inserts,
                // independently of whether the claim is new.
                claim_info_creates.push(ClaimInfoRow {
                    entity_id: eid,
                    region_id,
                    name: e.row.name.clone(),
                    bank: false,
                    marketplace: false,
                    waystone: false,
                    research: Vec::new(),
                });
            }
            Some(prev) if prev.row.name != e.row.name => {
                claim_info_updates.push(ClaimInfoUpdate {
                    entity_id: eid,
                    field: ClaimInfoField::Name(e.row.name.clone()),
                });
            }
            _ => {}
        }
        // Ownership lives on `claim_member` as a derived flag, so an owner
        // change is handed to the relay module as the claim's new owner id and
        // it re-derives the flag across that claim's membership rows.
        let owner_changed = existing_delete
            .map(|d| d.row.owner_player_entity_id != e.row.owner_player_entity_id)
            .unwrap_or(true);
        if owner_changed {
            claim_owner_updates.push(ClaimOwnerRow {
                claim_entity_id: eid,
                owner_player_entity_id: e.row.owner_player_entity_id,
            });
        }
    }

    // Claim membership deltas. A delete without a matching insert means the
    // member left (or was removed); an insert whose tracked fields differ from
    // the matching delete is a permission change. Members of a claim that is
    // itself being deleted are skipped — `delete_claims` drops them by claim.
    for e in &update.claim_member_state.deletes {
        if !update
            .claim_member_state
            .inserts
            .iter()
            .any(|ins| ins.row.entity_id == e.row.entity_id)
        {
            claim_member_deletes.push(e.row.entity_id);
        }
    }
    for e in &update.claim_member_state.inserts {
        let eid = e.row.entity_id;
        if claim_delete_set.contains(&e.row.claim_entity_id) {
            continue;
        }
        let new = ClaimMemberData::from_row(&e.row);
        if let Some(prev) = update
            .claim_member_state
            .deletes
            .iter()
            .find(|d| d.row.entity_id == eid)
            && ClaimMemberData::from_row(&prev.row) == new
        {
            // Update touched only untracked fields (e.g. user_name) — ignore.
            continue;
        }
        // `claim_owners` was already advanced by update_join_maps, so a claim
        // that changed hands in this same batch stamps the new owner here.
        let owner =
            region.claim_owners.get(&e.row.claim_entity_id) == Some(&e.row.player_entity_id);
        claim_member_upserts.push(new.into_row(eid, region_id, owner));
    }

    let mut claim_research_changes: HashMap<u64, Vec<i32>> = HashMap::new();
    for e in &update.claim_tech_state.deletes {
        claim_research_changes.insert(e.row.entity_id, Vec::new());
    }
    for e in &update.claim_tech_state.inserts {
        claim_research_changes.insert(e.row.entity_id, e.row.learned.clone());
    }
    for (eid, research) in claim_research_changes {
        if claim_delete_set.contains(&eid) {
            continue;
        }
        claim_info_updates.push(ClaimInfoUpdate {
            entity_id: eid,
            field: ClaimInfoField::Research(research),
        });
    }

    let mut claim_bank_changes: HashMap<u64, bool> = HashMap::new();
    for e in &update.bank_state.deletes {
        claim_bank_changes.insert(e.row.claim_entity_id, false);
    }
    for e in &update.bank_state.inserts {
        claim_bank_changes.insert(e.row.claim_entity_id, true);
    }
    for (eid, bank) in claim_bank_changes {
        if claim_delete_set.contains(&eid) {
            continue;
        }
        claim_info_updates.push(ClaimInfoUpdate {
            entity_id: eid,
            field: ClaimInfoField::Bank(bank),
        });
    }

    let mut claim_marketplace_changes: HashMap<u64, bool> = HashMap::new();
    for e in &update.marketplace_state.deletes {
        claim_marketplace_changes.insert(e.row.claim_entity_id, false);
    }
    for e in &update.marketplace_state.inserts {
        claim_marketplace_changes.insert(e.row.claim_entity_id, true);
    }
    for (eid, marketplace) in claim_marketplace_changes {
        if claim_delete_set.contains(&eid) {
            continue;
        }
        claim_info_updates.push(ClaimInfoUpdate {
            entity_id: eid,
            field: ClaimInfoField::Marketplace(marketplace),
        });
    }

    let mut claim_waystone_changes: HashMap<u64, bool> = HashMap::new();
    for e in &update.waystone_state.deletes {
        claim_waystone_changes.insert(e.row.claim_entity_id, false);
    }
    for e in &update.waystone_state.inserts {
        claim_waystone_changes.insert(e.row.claim_entity_id, true);
    }
    for (eid, waystone) in claim_waystone_changes {
        if claim_delete_set.contains(&eid) {
            continue;
        }
        claim_info_updates.push(ClaimInfoUpdate {
            entity_id: eid,
            field: ClaimInfoField::Waystone(waystone),
        });
    }

    // Trade orders. A delete+insert pair for the same id is an in-place update
    // (stock change). Traveler orders are never mirrored, on either side.
    for e in &update.trade_order_state.deletes {
        if e.row.traveler_trade_order_id.is_some() {
            continue;
        }
        let replaced =
            update.trade_order_state.inserts.iter().any(|i| {
                i.row.entity_id == e.row.entity_id && i.row.traveler_trade_order_id.is_none()
            });
        if !replaced {
            trade_order_deletes.push(e.row.entity_id);
        }
    }
    for e in &update.trade_order_state.inserts {
        if let Some(order) = TradeOrderData::from_row(&e.row) {
            let claim = region.shop_meta(order.shop_entity_id).claim_entity_id;
            let active = region.barter_stalls.contains(&order.shop_entity_id);
            trade_order_upserts.push(order.into_row(e.row.entity_id, region_id, claim, active));
        }
    }

    // Shop changes. `update_join_maps` has already folded this batch into the
    // shop maps, so `shop_meta` / `shop_info_row` are current.
    //
    // `claim_changed`: shops whose claim moved, re-stamped onto their trade
    // orders. Orders inserted in this same batch were joined above and the
    // relay reducer skips no-op rewrites, so overlap is harmless.
    //
    // `meta_changed`: shops whose claim/name/owner/kind may have changed, or
    // that appeared/vanished; their `shop_info` row (if any) is re-sent whole.
    let mut claim_changed: HashSet<u64> = HashSet::new();
    let mut meta_changed: HashSet<u64> = HashSet::new();
    for e in &update.building_state.inserts {
        match update
            .building_state
            .deletes
            .iter()
            .find(|d| d.row.entity_id == e.row.entity_id)
        {
            Some(prev) => {
                if prev.row.claim_entity_id != e.row.claim_entity_id {
                    claim_changed.insert(e.row.entity_id);
                    meta_changed.insert(e.row.entity_id);
                } else if prev.row.building_description_id != e.row.building_description_id {
                    meta_changed.insert(e.row.entity_id);
                }
            }
            None => {
                meta_changed.insert(e.row.entity_id);
            }
        }
    }
    for e in &update.building_state.deletes {
        if !update
            .building_state
            .inserts
            .iter()
            .any(|i| i.row.entity_id == e.row.entity_id)
        {
            meta_changed.insert(e.row.entity_id);
        }
    }
    for e in &update.building_nickname_state.deletes {
        // A delete without a matching insert clears the nickname.
        if !update
            .building_nickname_state
            .inserts
            .iter()
            .any(|i| i.row.entity_id == e.row.entity_id)
        {
            meta_changed.insert(e.row.entity_id);
        }
    }
    for e in &update.building_nickname_state.inserts {
        let unchanged = update
            .building_nickname_state
            .deletes
            .iter()
            .any(|d| d.row.entity_id == e.row.entity_id && d.row.nickname == e.row.nickname);
        if !unchanged {
            meta_changed.insert(e.row.entity_id);
        }
    }
    for e in &update.deployable_state_v_2.inserts {
        match update
            .deployable_state_v_2
            .deletes
            .iter()
            .find(|d| d.row.entity_id == e.row.entity_id)
        {
            Some(prev) => {
                if prev.row.claim_entity_id != e.row.claim_entity_id {
                    claim_changed.insert(e.row.entity_id);
                    meta_changed.insert(e.row.entity_id);
                } else if prev.row.nickname != e.row.nickname
                    || prev.row.owner_id != e.row.owner_id
                    || prev.row.deployable_description_id != e.row.deployable_description_id
                {
                    meta_changed.insert(e.row.entity_id);
                }
            }
            // Brand-new deployables cannot have orders yet, but their
            // inventory may already be known if it arrived in an earlier batch.
            None => {
                meta_changed.insert(e.row.entity_id);
            }
        }
    }
    for e in &update.deployable_state_v_2.deletes {
        if !update
            .deployable_state_v_2
            .inserts
            .iter()
            .any(|i| i.row.entity_id == e.row.entity_id)
        {
            meta_changed.insert(e.row.entity_id);
        }
    }
    for shop_entity_id in claim_changed {
        shop_claim_updates.push(ShopClaimRow {
            shop_entity_id,
            claim_entity_id: region.shop_meta(shop_entity_id).claim_entity_id,
        });
    }

    // Shops entering/leaving the world (`barter_stall_state`): building
    // built/destroyed, trader stand placed/stowed. Their `shop_info` row comes
    // and goes and their orders' `active` flag follows. A delete+insert pair is
    // an in-place update of a row prism mirrors nothing from, so it is ignored.
    //
    // A destroyed stall building never comes back (a rebuild gets new ids), and
    // upstream deletes its orders and inventories as their own row deltas.
    // Those reach the relay module independently of this delete, in either
    // order: each reducer tolerates rows that are already gone.
    for e in &update.barter_stall_state.inserts {
        let eid = e.row.entity_id;
        if !update
            .barter_stall_state
            .deletes
            .iter()
            .any(|d| d.row.entity_id == eid)
        {
            meta_changed.insert(eid);
            shop_active_updates.push(ShopActiveRow {
                shop_entity_id: eid,
                active: true,
            });
        }
    }
    for e in &update.barter_stall_state.deletes {
        let eid = e.row.entity_id;
        if !update
            .barter_stall_state
            .inserts
            .iter()
            .any(|i| i.row.entity_id == eid)
        {
            shop_info_deletes.push(eid);
            shop_active_updates.push(ShopActiveRow {
                shop_entity_id: eid,
                active: false,
            });
        }
    }
    // A metadata change only re-sends rows that exist: most buildings and
    // deployables are not shops.
    for shop_entity_id in meta_changed {
        if let Some(row) = region.shop_info_row(region_id, shop_entity_id) {
            shop_info_upserts.push(row);
        }
    }

    // Shop inventories, passed straight through as half-updates (items /
    // cargo) that the relay module merges per shop. Upstream sends whole rows,
    // so the latest insert per inventory wins; a delete with no re-insert (the
    // shop left the world) clears the halves that inventory backed.
    let mut latest_inventory: HashMap<u64, &InventoryState> = HashMap::new();
    for e in &update.inventory_state.inserts {
        latest_inventory.insert(e.row.entity_id, &e.row);
    }
    for row in latest_inventory.values() {
        let pockets: Vec<PocketRow> = row.pockets.iter().map(pocket_row).collect();
        for (part, half) in inventory_halves(row.cargo_index, &pockets) {
            shop_inventory_updates.push(ShopInventoryUpdateRow {
                shop_entity_id: row.owner_entity_id,
                region_id,
                part,
                pockets: half.to_vec(),
            });
        }
    }
    for e in &update.inventory_state.deletes {
        if latest_inventory.contains_key(&e.row.entity_id) {
            continue;
        }
        let pockets: Vec<PocketRow> = e.row.pockets.iter().map(pocket_row).collect();
        for (part, _) in inventory_halves(e.row.cargo_index, &pockets) {
            shop_inventory_updates.push(ShopInventoryUpdateRow {
                shop_entity_id: e.row.owner_entity_id,
                region_id,
                part,
                pockets: Vec::new(),
            });
        }
    }

    // Sales. Upstream event rows arrive as insert/delete pairs; only inserts matter.
    trade_event_inserts.extend(
        update
            .barter_stall_inventory_event
            .inserts
            .iter()
            .filter_map(|e| TradeEventRow::from_upstream(region_id, &e.row)),
    );

    send_relay(
        &sinks.relay_tx,
        resource_deletes.into_iter().map(RelayMsg::DeleteResource),
    );
    send_relay(
        &sinks.relay_tx,
        resource_upserts.into_iter().map(RelayMsg::InsertResource),
    );
    send_relay(
        &sinks.relay_tx,
        growth_timer_upserts
            .into_iter()
            .map(RelayMsg::InsertGrowthTimer),
    );
    send_relay(
        &sinks.relay_tx,
        enemy_deletes.into_iter().map(RelayMsg::DeleteEnemy),
    );
    send_relay(
        &sinks.relay_tx,
        enemy_upserts.into_iter().map(RelayMsg::InsertEnemy),
    );
    send_relay(
        &sinks.relay_tx,
        herd_deletes.into_iter().map(RelayMsg::DeleteHerd),
    );
    send_relay(
        &sinks.relay_tx,
        herd_upserts.into_iter().map(RelayMsg::UpsertHerd),
    );
    send_relay(
        &sinks.relay_tx,
        player_upserts.into_iter().map(RelayMsg::UpsertPlayer),
    );
    send_relay(
        &sinks.relay_tx,
        player_state_upserts
            .into_iter()
            .map(RelayMsg::UpsertPlayerState),
    );
    if !mobile_moves.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::MoveMobileEntities(mobile_moves)),
        );
    }
    if !player_online_ids.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::SetPlayersOnline(player_online_ids)),
        );
    }
    if !player_offline_ids.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::SetPlayersOffline(player_offline_ids)),
        );
    }
    if !player_renames.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::RenamePlayers(player_renames)),
        );
    }
    if !recipe_upserts.is_empty() {
        history_msgs.push(HistoryMsg::UpsertRecipeMeta(recipe_upserts.clone()));
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertRecipeMeta(recipe_upserts)),
        );
    }
    if !recipe_deletes.is_empty() {
        history_msgs.push(HistoryMsg::DeleteRecipeMeta(recipe_deletes.clone()));
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::DeleteRecipeMeta(recipe_deletes)),
        );
    }
    if !craft_upserts.is_empty() {
        history_msgs.push(HistoryMsg::UpsertCrafts(craft_upserts.clone()));
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertCrafts(craft_upserts)),
        );
    }
    if !craft_public_updates.is_empty() {
        history_msgs.push(HistoryMsg::ToggleCraftPublic(craft_public_updates.clone()));
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::ToggleCraftPublic(craft_public_updates)),
        );
    }
    if !craft_progress_deltas.is_empty() {
        history_msgs.push(HistoryMsg::ApplyCraftProgressDeltas(
            craft_progress_deltas.clone(),
        ));
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::ApplyCraftProgressDeltas(craft_progress_deltas)),
        );
    }
    if !craft_expiries.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::ScheduleCraftExpiry(craft_expiries)),
        );
    }
    if !claim_meta_upserts.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertClaimMeta(claim_meta_upserts)),
        );
    }
    if !claim_supply_upserts.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertClaimSupply(claim_supply_upserts)),
        );
    }
    if !claim_info_creates.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertClaimInfo(claim_info_creates)),
        );
    }
    if !claim_info_updates.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpdateClaimInfo(claim_info_updates)),
        );
    }
    if !claim_deletes.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::DeleteClaims(claim_deletes)),
        );
    }
    if !claim_member_deletes.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::DeleteClaimMembers(claim_member_deletes)),
        );
    }
    if !claim_member_upserts.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertClaimMembers(claim_member_upserts)),
        );
    }
    if !claim_owner_updates.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::SetClaimOwners(claim_owner_updates)),
        );
    }
    if !trade_order_upserts.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertTradeOrders(trade_order_upserts)),
        );
    }
    if !trade_order_deletes.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::DeleteTradeOrders(trade_order_deletes)),
        );
    }
    if !shop_claim_updates.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::SetShopClaims(shop_claim_updates)),
        );
    }
    if !shop_info_upserts.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpsertShopInfo(shop_info_upserts)),
        );
    }
    if !shop_info_deletes.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::DeleteShopInfo(shop_info_deletes)),
        );
    }
    if !shop_active_updates.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::SetShopActive(shop_active_updates)),
        );
    }
    if !shop_inventory_updates.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::UpdateShopInventories(shop_inventory_updates)),
        );
    }
    if !trade_event_inserts.is_empty() {
        send_relay(
            &sinks.relay_tx,
            std::iter::once(RelayMsg::InsertTradeEvents(trade_event_inserts)),
        );
    }
    send_history(&sinks.history_tx, history_msgs.into_iter());
}

/// If `growth_resource_tags` is configured, emit targeted
/// `resource_growth_timer` subscription requests for the given resources
/// (`(entity_id, resource_id)` pairs) whose `resource_desc` tag matches.
/// Requests are chunked ([`GROWTH_TIMER_SUB_CHUNK`]) so no single subscription
/// carries an unbounded query list. Shared by the sync-phase sweep and the
/// live-phase spawn path. Returns the number of resources requested.
fn request_tagged_growth_timers(
    region_id: u8,
    resources: impl Iterator<Item = (u64, i32)>,
    region: &super::join::RegionJoinState,
    sinks: &ProcessorHandle,
) -> usize {
    let Some(tags) = &sinks.pipelines.growth_resource_tags else {
        return 0;
    };
    if tags.is_empty() {
        return 0;
    }
    let mut requested = 0usize;
    let mut batch: Vec<u64> = Vec::new();
    for (entity_id, resource_id) in resources {
        if let Some(tag) = region.resource_desc_tags.get(&resource_id)
            && tags.iter().any(|t| t == tag)
        {
            requested += 1;
            batch.push(entity_id);
            if batch.len() >= GROWTH_TIMER_SUB_CHUNK {
                let _ = sinks.growth_sub_tx.send(GrowthTimerSubRequest {
                    region_id,
                    entity_ids: std::mem::take(&mut batch),
                });
            }
        }
    }
    if !batch.is_empty() {
        let _ = sinks.growth_sub_tx.send(GrowthTimerSubRequest {
            region_id,
            entity_ids: batch,
        });
    }
    requested
}

fn has_progressive_action_state_change(update: &DbUpdate, eid: u64) -> bool {
    update
        .progressive_action_state
        .inserts
        .iter()
        .any(|ins| ins.row.entity_id == eid)
        || update
            .progressive_action_state
            .deletes
            .iter()
            .any(|del| del.row.entity_id == eid)
}

fn send_relay(tx: &tokio::sync::mpsc::Sender<RelayMsg>, msgs: impl Iterator<Item = RelayMsg>) {
    let mut dropped = 0usize;
    for msg in msgs {
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(msg)) = tx.try_send(msg) {
            counter!("prism_relay_dropped_total", "kind" => msg.kind()).increment(1);
            dropped += 1;
        }
    }
    if dropped > 0 {
        debug!("relay channel full — dropped {} messages", dropped);
    }
}

fn send_history(
    tx: &Option<tokio::sync::mpsc::Sender<HistoryMsg>>,
    msgs: impl Iterator<Item = HistoryMsg>,
) {
    let Some(tx) = tx else {
        return;
    };
    let mut dropped = 0usize;
    for msg in msgs {
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) = tx.try_send(msg) {
            dropped += 1;
        }
    }
    if dropped > 0 {
        debug!("history channel full — dropped {} messages", dropped);
    }
}
