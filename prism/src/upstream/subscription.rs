//! Pipeline definitions — named bundles of upstream subscription queries.
//!
//! Each pipeline is subscribed sequentially via [`subscribe_all`] (smaller
//! subscriptions are empirically more reliable than one giant one). Pipelines
//! are intentionally non-overlapping: when a future feature needs data that
//! some existing pipeline already subscribes to, it should consume the
//! existing pipeline's updates rather than declare its own subscription.

use std::time::Duration;

use log::info;
use tokio::sync::{mpsc::unbounded_channel, oneshot};
use upstream_bindings::region::WorldRegionState;
use upstream_bindings::region::{DbConnection, ErrorContext, SubscriptionEventContext};
use upstream_bindings::sdk::{DbContext as _, Error as SdkError};

/// How long to wait for the `world_region_state` row before giving up (and
/// letting the connection reconnect).
const BOUNDS_TIMEOUT: Duration = Duration::from_secs(60);
/// Pause between rows of chunk subscriptions, to give the server time to catch up.
const ROW_DELAY: Duration = Duration::from_millis(500);
/// Overworld dimension id (the only one prism relays).
const OVERWORLD: u32 = 1;

/// Chunk-grid bounds of one region, from its `world_region_state` row. Chunk
/// coordinates are in `[min, max)` on each axis.
#[derive(Debug, Clone, Copy)]
pub struct RegionBounds {
    pub min_x: u32,
    pub min_z: u32,
    pub max_x: u32,
    pub max_z: u32,
}

impl RegionBounds {
    /// Mirrors the server's bounds calculation (`surrounding_and_including`):
    /// the global module (`region_index == 0`) spans every region.
    pub fn from_row(r: &WorldRegionState) -> Self {
        let mul = if r.region_index == 0 {
            r.region_count_sqrt as u32
        } else {
            1
        };
        let min_x = r.region_min_chunk_x as u32;
        let min_z = r.region_min_chunk_z as u32;
        Self {
            min_x,
            min_z,
            max_x: min_x + r.region_width_chunks as u32 * mul,
            max_z: min_z + r.region_height_chunks as u32 * mul,
        }
    }

    /// Number of chunk subscriptions the Resources pipeline will open.
    pub fn chunk_count(&self) -> usize {
        (self.max_x.saturating_sub(self.min_x) as usize)
            * (self.max_z.saturating_sub(self.min_z) as usize)
    }
}

/// Server-side `ChunkCoordinates::chunk_index` (BitCraftServer
/// `game/coordinates/chunk_coordinates.rs`).
fn chunk_index(x: u32, z: u32, dimension: u32) -> u64 {
    if dimension == 0 {
        return 0;
    }
    (dimension as u64 - 1) * 1_000_000 + z as u64 * 1000 + x as u64 + 1
}

/// Per-chunk queries: the `resource_state` and/or `herd_state` joins plus every
/// `location_state` row in the chunk (shared by both).
fn chunk_queries(chunk_index: u64, resources: bool, herds: bool) -> Vec<String> {
    let mut queries = Vec::with_capacity(3);
    if resources {
        queries.push(format!(
            "SELECT res.* FROM resource_state res \
             JOIN location_state loc ON res.entity_id = loc.entity_id \
             WHERE loc.chunk_index = {chunk_index};"
        ));
    }
    if herds {
        queries.push(format!(
            "SELECT hs.* FROM herd_state hs \
             JOIN location_state loc ON hs.entity_id = loc.entity_id \
             WHERE loc.chunk_index = {chunk_index};"
        ));
    }
    // All locations in the chunk; joined against the resource/herd rows
    // locally (see `update_join_maps`), as the server-side join is too slow.
    queries.push(format!(
        "SELECT * FROM location_state WHERE chunk_index = {chunk_index};"
    ));
    queries
}

use crate::config::PipelinesConfig;

/// All pipeline kinds. Order is the subscription order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pipeline {
    /// Chunk-indexed location data, enabled by the `resources` and/or
    /// `enemies` pipeline flags:
    /// - `resources`: `resource_state` + `location_state`. Feeds the relay
    ///   `resource_location` table (dim == 1).
    /// - `herds`: `herd_state` + `location_state` (herds are static spawners,
    ///   not mobile). Feeds the relay `herd_location` table (dim == 1).
    ///
    /// Upstream no longer allows one big join, so this pipeline first
    /// subscribes `world_region_state` (to learn the region's chunk bounds),
    /// then subscribes once per overworld chunk index: the enabled state-table
    /// joins plus all `location_state` rows of the chunk (joined locally).
    /// Chunks are subscribed one "row" (fixed chunk X) at a time, all Z in a
    /// row in parallel. See [`subscribe_all`].
    Chunks { resources: bool, herds: bool },
    /// `resource_desc` (resource_id → tag map), which drives the targeted
    /// per-resource `resource_growth_timer` subscriptions (see
    /// [`crate::config::PipelinesConfig::growth_resource_tags`]) that feed the
    /// relay `growth_timer` table.
    GrowthTimers,
    /// `enemy_state` + `mobile_entity_state` join. Feeds the relay
    /// `enemy_location` table (dim == 1).
    /// Also `enemy_ai_params_desc` (id → enemy_type map) for the relay
    /// `herd_location` table (dim == 1); the herds themselves come from the
    /// [`Pipeline::Chunks`] subscriptions.
    Enemies,
    /// `player_state` + `mobile_entity_state` join. Feeds the relay
    /// `player_location` table (dim == 1) **and** the history sink
    /// (heatmap, dim == 1).
    Players,
    /// `user_state` (for reducer identity mapping) +
    /// `progressive_action_state` + `public_progressive_action_state` (public flag) +
    /// `crafting_recipe_desc` (for stats) + `building_state` (for claim id).
    /// Feeds craft meta, progress, and contribution (and recipe meta).
    Crafts,
    /// `claim_state` (existence/deletion/ownership) + `claim_local_state`
    /// (location, supplies, upkeep) + `claim_tech_state` (research) +
    /// `waystone_state` / `bank_state` / `marketplace_state` (auxiliary
    /// buildings) + `claim_member_state` (per-player membership + permission
    /// flags). Feeds the relay `claim_meta`, `claim_info`, `claim_supply`, and
    /// `claim_member` tables.
    Claims,
    /// `world_region_name_state` + `world_region_state` +
    /// `region_control_info`, collated into a single relay `region` row per
    /// region.
    Regions,
    /// `trade_order_state` + `barter_stall_inventory_event` (completed sales,
    /// an upstream event table), joined with `building_state` (claim, kind),
    /// `building_nickname_state` and `deployable_state_v2` (claim, nickname,
    /// owner, kind) for each order's shop, plus `barter_stall_state` (one row
    /// per shop in the world: stall buildings and placed trader stands; stowed
    /// stands have none) and those shops' `inventory_state` rows. Feeds the
    /// relay `trade_order`, `shop_info`, `shop_inventory` and `trade_event`
    /// tables. `building_state` duplicates the Crafts subscription; identical
    /// queries are deduped server-side.
    ///
    /// `inventory_state` is large and hot, so it is joined server-side on
    /// `barter_stall_state` (both join columns indexed) and only shop
    /// inventories are delivered. The join side has one row per shop, so each
    /// inventory arrives once; joining on `trade_order_state` instead would
    /// deliver (and re-deliver on every change) one copy per order.
    Trades,
}

impl Pipeline {
    fn queries(self) -> Vec<String> {
        match self {
            // Bootstrap only; the per-chunk queries are issued by
            // `subscribe_all` once the bounds are known.
            Pipeline::Chunks { .. } => vec!["SELECT * FROM world_region_state;".into()],
            // resource_id → tag map for targeted resource_growth_timer subs
            Pipeline::GrowthTimers => vec!["SELECT * FROM resource_desc;".into()],
            Pipeline::Enemies => vec![
                "SELECT * FROM enemy_state;".into(),
                "SELECT * FROM mobile_entity_state;".into(),
                "SELECT * FROM enemy_ai_params_desc;".into(),
            ],
            Pipeline::Players => vec![
                "SELECT * FROM mobile_entity_state;".into(),
                "SELECT * FROM player_username_state;".into(),
                "SELECT * FROM signed_in_player_state;".into(),
            ],
            Pipeline::Crafts => vec![
                "SELECT * FROM crafting_recipe_desc;".into(),
                "SELECT * FROM user_state;".into(),
                "SELECT * FROM progressive_action_state;".into(),
                "SELECT * FROM public_progressive_action_state;".into(),
                "SELECT * FROM craft_event;".into(),
                "SELECT * FROM building_state;".into(),
            ],
            Pipeline::Claims => vec![
                "SELECT * FROM claim_state;".into(),
                "SELECT * FROM claim_local_state;".into(),
                "SELECT * FROM claim_tech_state;".into(),
                "SELECT * FROM waystone_state;".into(),
                "SELECT * FROM bank_state;".into(),
                "SELECT * FROM marketplace_state;".into(),
                "SELECT * FROM claim_member_state;".into(),
            ],
            Pipeline::Regions => vec![
                "SELECT * FROM world_region_name_state;".into(),
                "SELECT * FROM world_region_state;".into(),
                "SELECT * FROM region_control_info;".into(),
            ],
            Pipeline::Trades => vec![
                "SELECT * FROM building_state;".into(),
                "SELECT * FROM building_nickname_state;".into(),
                "SELECT * FROM deployable_state_v2;".into(),
                "SELECT * FROM trade_order_state;".into(),
                "SELECT * FROM barter_stall_state;".into(),
                "SELECT inv.* FROM inventory_state inv \
                 JOIN barter_stall_state b ON inv.owner_entity_id = b.entity_id;"
                    .into(),
                "SELECT * FROM barter_stall_inventory_event;".into(),
            ],
        }
    }
}

pub fn enabled_pipelines(cfg: &PipelinesConfig) -> Vec<Pipeline> {
    let mut out = Vec::new();
    if cfg.resources || cfg.enemies {
        out.push(Pipeline::Chunks {
            resources: cfg.resources,
            herds: cfg.enemies,
        });
    }
    if cfg.growth_timers {
        out.push(Pipeline::GrowthTimers);
    }
    if cfg.enemies {
        out.push(Pipeline::Enemies);
    }
    if cfg.players {
        out.push(Pipeline::Players);
    }
    if cfg.crafts {
        out.push(Pipeline::Crafts);
    }
    if cfg.claims {
        out.push(Pipeline::Claims);
    }
    if cfg.regions {
        out.push(Pipeline::Regions);
    }
    if cfg.trades {
        out.push(Pipeline::Trades);
    }
    out
}

/// Sequentially subscribe to each pipeline's queries on the given connection.
/// Must be polled concurrently with the connection's message loop
/// (`DbConnection::run_async`), which is what delivers the applied callbacks.
///
/// `bounds_rx` yields the region's [`RegionBounds`] once the connection's
/// drain task sees the `world_region_state` row; it is required for (and only
/// used by) the Chunks pipeline.
///
/// `region` is used only for log messages.
pub async fn subscribe_all(
    ctx: &DbConnection,
    region: &str,
    pipelines: Vec<Pipeline>,
    mut bounds_rx: Option<oneshot::Receiver<RegionBounds>>,
) -> Result<(), SdkError> {
    let total = pipelines.len();
    for (idx, pipeline) in pipelines.into_iter().enumerate() {
        info!(
            "[{region}] [{}/{total}] subscribing pipeline {pipeline:?}",
            idx + 1
        );
        subscribe_batch(ctx, vec![pipeline.queries()]).await?;

        if let Pipeline::Chunks { resources, herds } = pipeline {
            let Some(rx) = bounds_rx.take() else { continue };
            let bounds = match tokio::time::timeout(BOUNDS_TIMEOUT, rx).await {
                Ok(Ok(b)) => b,
                _ => {
                    log::error!(
                        "[{region}] no world_region_state received; cannot subscribe chunks"
                    );
                    return Err(SdkError::Disconnected);
                }
            };
            info!(
                "[{region}] subscribing chunks x {}..{}, z {}..{} ({} chunks)",
                bounds.min_x,
                bounds.max_x,
                bounds.min_z,
                bounds.max_z,
                bounds.chunk_count()
            );
            let started = std::time::Instant::now();
            let rows = bounds.max_x.saturating_sub(bounds.min_x);
            for x in bounds.min_x..bounds.max_x {
                // One row of chunks in parallel; wait for it before the next.
                let row_start = std::time::Instant::now();
                let row = (bounds.min_z..bounds.max_z)
                    .map(|z| chunk_queries(chunk_index(x, z, OVERWORLD), resources, herds))
                    .collect();
                subscribe_batch(ctx, row).await?;
                // Let the server catch up before the next row.
                tokio::time::sleep(ROW_DELAY).await;
                let done = x - bounds.min_x + 1;
                let row_elapsed = row_start.elapsed();
                if done % 5 == 0 || done == rows || row_elapsed > Duration::from_secs(5) {
                    info!(
                        "[{region}] chunks: row {done}/{rows} applied (last row {:.1?}, total {:.1?})",
                        row_elapsed,
                        started.elapsed()
                    );
                }
            }
        }
    }
    Ok(())
}

/// Issue one subscription per query set and wait until all are applied.
/// Any subscription error aborts with that error.
async fn subscribe_batch(ctx: &DbConnection, batch: Vec<Vec<String>>) -> Result<(), SdkError> {
    let n = batch.len();
    let (tx, mut rx) = unbounded_channel::<Result<(), SdkError>>();
    for queries in batch {
        let tx_err = tx.clone();
        let tx_ok = tx.clone();
        ctx.subscription_builder()
            .on_error(move |_: &ErrorContext, e: SdkError| {
                let _ = tx_err.send(Err(e));
            })
            .on_applied(move |_: &SubscriptionEventContext| {
                let _ = tx_ok.send(Ok(()));
            })
            .subscribe(queries);
    }
    for _ in 0..n {
        // `tx` is still alive here, so `recv` only returns on a message.
        rx.recv().await.expect("sender held by this function")?;
    }
    Ok(())
}
