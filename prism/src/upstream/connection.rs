//! Per-region connection lifecycle: connect → subscribe → forward updates →
//! reconnect on error → exit cleanly on shutdown.

use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use cron::Schedule;
use log::{debug, error, info, warn};
use metrics::{counter, gauge};
use tokio::sync::{broadcast, oneshot};
use tokio::sync::mpsc::{Sender, UnboundedReceiver, UnboundedSender, unbounded_channel};
use upstream_bindings::ext::ctx::RunUntil;
use upstream_bindings::region::{DbConnection, DbUpdate, Reducer};
// `SubscriptionHandle` is imported anonymously purely to bring its
// `unsubscribe` method into scope without colliding with the concrete
// `region::SubscriptionHandle` type.
use upstream_bindings::sdk::{DbContext, Event, SubscriptionHandle as _};

use super::subscription::{Pipeline, RegionBounds, enabled_pipelines, subscribe_all};
use super::{Phase, RegionUpdate};
use crate::config::{Config, DumpScheduleConfig, RegionConfig};
use crate::dumper::table_extract::SupportedTable;
use crate::dumper::{DumpMsg, table_extract};
use crate::shutdown::SharedShutdown;

const UPSTREAM_URI: &str = "https://bitcraft-early-access.spacetimedb.com";
const RECONNECT_BACKOFF_STEPS: [Duration; 5] = [
    Duration::from_secs(5),
    Duration::from_secs(30),
    Duration::from_secs(60),
    Duration::from_secs(180),
    Duration::from_secs(300),
];
/// Maximum time to wait for a dump subscription to deliver rows.
const DUMP_TIMEOUT: Duration = Duration::from_secs(60);

fn error_is_normal_disconnect(e: &upstream_bindings::sdk::Error) -> bool {
    matches!(e, upstream_bindings::sdk::Error::Disconnected)
}

#[allow(clippy::too_many_arguments)]
pub async fn run_region(
    config: Arc<Config>,
    region: RegionConfig,
    reconnect_offset: Duration,
    proc_tx: UnboundedSender<RegionUpdate>,
    dump_tx: Sender<DumpMsg>,
    mut growth_sub_rx: UnboundedReceiver<Vec<u64>>,
    shutdown: SharedShutdown,
    dump_manual_trigger_tx: Option<broadcast::Sender<()>>,
) -> Result<()> {
    let token = config.token_for(&region).map(str::to_string);
    if token.is_none() {
        warn!(
            "[{}] no token available; connecting without one",
            region.name
        );
    }
    let host = if config.upstream.host.is_empty() {
        UPSTREAM_URI.to_string()
    } else {
        config.upstream.host.clone()
    };
    // Spawn one persistent dump-schedule task per schedule entry.  Each task
    // creates its own short-lived connection when the interval fires so that
    // dump subscriptions are completely independent of the main connection.
    for cfg in config.dumps_for(&region) {
        let manual_trigger_rx = dump_manual_trigger_tx.as_ref().map(|tx| tx.subscribe());
        tokio::spawn(run_dump_schedule(
            host.clone(),
            region.name.clone(),
            token.clone(),
            cfg.clone(),
            dump_tx.clone(),
            shutdown.clone(),
            manual_trigger_rx,
        ));
    }

    let pipelines = enabled_pipelines(&config.pipelines);
    if pipelines.is_empty() {
        warn!("[{}] no pipelines enabled; skipping region", region.name);
        return Ok(());
    }

    let mut reconnect_backoff_idx = 0usize;

    loop {
        // The cacheless update channel is private to one connection — we
        // drain it from a helper task that re-emits tagged updates.
        //
        // The sync→live boundary is derived from the drained stream itself:
        // each pipeline's `subscribe()` call yields exactly one combined
        // `Event::SubscribeApplied` message (queries batched into a single
        // query_id — see `subscription::queue_subscribe`), so counting those
        // events against the enabled pipeline count tells us, from inside the
        // FIFO drain loop, exactly which message is the last sync-phase one.
        // This intentionally avoids a separate `AtomicU8` phase flag read at
        // dequeue time: the SDK invokes a subscription's `on_applied`
        // callback *before* sending that same message's row data into this
        // channel (see `DbContextImpl::apply_update`), so a flag set from
        // `on_applied` can race ahead of — and mistag — messages still
        // sitting in this channel's backlog. Deriving the boundary from the
        // count of messages already dequeued makes that race impossible.
        let (cache_tx, mut cache_rx) = unbounded_channel::<(DbUpdate, Event<Reducer>)>();
        let drain_tx = proc_tx.clone();
        let drain_region = region.id;
        let region_label = region.name.clone();
        // Expected number of `SubscribeApplied` events. Starts at one per
        // pipeline; the Resources pipeline additionally opens one subscription
        // per chunk, a count only known once its bootstrap `world_region_state`
        // row arrives (in the same message as that subscription's own applied
        // event, so it is accounted for before the live check below).
        let mut expected_applied = pipelines.len();
        let (bounds_tx, bounds_rx) = oneshot::channel::<RegionBounds>();
        let mut bounds_tx = pipelines
            .iter()
            .any(|p| matches!(p, Pipeline::Chunks { .. }))
            .then_some(bounds_tx);
        let bounds_rx = bounds_tx.is_some().then_some(bounds_rx);
        let drain = tokio::spawn(async move {
            let label = region_label.as_str().to_owned();
            let mut applied_count = 0usize;
            let mut is_live = false;
            while let Some(update) = cache_rx.recv().await {
                counter!("prism_upstream_messages_total", "region" => label.clone()).increment(1);
                if bounds_tx.is_some() {
                    if let Some(e) = update.0.world_region_state.inserts.first() {
                        let bounds = RegionBounds::from_row(&e.row);
                        expected_applied += bounds.chunk_count();
                        if let Some(tx) = bounds_tx.take() {
                            let _ = tx.send(bounds);
                        }
                    }
                }
                if !is_live && matches!(update.1, Event::SubscribeApplied) {
                    applied_count += 1;
                    if applied_count >= expected_applied {
                        is_live = true;
                    }
                }
                let phase = if is_live { Phase::Live } else { Phase::Syncing };
                let _ = drain_tx.send(RegionUpdate {
                    region_id: drain_region,
                    phase,
                    update: update.0,
                });
            }
        });

        let region_name_for_log = region.name.clone();
        let region_name_for_disconnect = region.name.clone();
        let connected_this_attempt = Arc::new(AtomicBool::new(false));
        let connected_flag = connected_this_attempt.clone();

        info!("[{}] connecting...", region.name);
        let mut builder = DbConnection::builder()
            .with_uri(&host)
            .with_database_name(&region.name);
        if let Some(token) = token.as_deref() {
            builder = builder.with_token(Some(token));
        }
        let built = builder
            .with_channel_and_event(cache_tx.clone())
            .on_connect(move |_ctx, _id, _tok| {
                connected_flag.store(true, Ordering::Relaxed);
                info!(
                    "[{}] connected; starting subscriptions",
                    region_name_for_log
                );
            })
            .on_disconnect(move |_ectx, err| match err {
                Some(e) if error_is_normal_disconnect(&e) => {
                    info!("[{}] disconnected", region_name_for_disconnect)
                }
                Some(e) => warn!("[{}] disconnected: {:?}", region_name_for_disconnect, e),
                None => info!("[{}] disconnected", region_name_for_disconnect),
            })
            .build();

        match built {
            Ok(con) => {
                let Some(signal) = shutdown.lock().await.register() else {
                    drop(cache_tx);
                    let _ = drain.await;
                    return Ok(());
                };
                if let Err(e) = run_connection(
                    &con,
                    signal,
                    &mut growth_sub_rx,
                    &region.name,
                    pipelines.clone(),
                    bounds_rx,
                )
                .await
                {
                    error!("[{}] connection ended with error: {:?}", region.name, e);
                }
            }
            Err(e) => {
                error!("[{}] failed to build connection: {:?}", region.name, e);
            }
        }

        // Wake the drain task by dropping the original sender side; it will
        // exit once the cacheless channel is closed inside the SDK on disconnect.
        drop(cache_tx);
        let _ = drain.await;

        // Check shutdown — if triggered while we were running, exit.
        {
            let mut sd = shutdown.lock().await;
            if sd.register().is_none() {
                return Ok(());
            }
            // register() returned a fresh receiver because we're still alive;
            // we don't need it here, drop it.
        }

        let connected = connected_this_attempt.load(Ordering::Relaxed);
        if connected {
            reconnect_backoff_idx = 0;
        }
        let reconnect_backoff = RECONNECT_BACKOFF_STEPS[reconnect_backoff_idx] + reconnect_offset;
        if !connected {
            reconnect_backoff_idx =
                (reconnect_backoff_idx + 1).min(RECONNECT_BACKOFF_STEPS.len() - 1);
        }

        counter!("prism_reconnect_total", "region" => region.name.clone()).increment(1);
        warn!("[{}] reconnecting in {:?}", region.name, reconnect_backoff);
        // Wait the backoff but bail early on shutdown.
        let Some(signal) = shutdown.lock().await.register() else {
            return Ok(());
        };
        tokio::select! {
            _ = signal => return Ok(()),
            _ = tokio::time::sleep(reconnect_backoff) => {}
        }
    }
}

/// Drive the live connection until shutdown or disconnect. Mirrors
/// [`RunUntil::run_until`] but also services growth-timer subscription requests
/// from the processor on the *same* live connection (see
/// [`subscribe_growth_timers`]). Servicing a request only queues a pending
/// subscription (a synchronous, non-blocking operation), so it never stalls the
/// message loop that `exec` drives.
async fn run_connection(
    con: &DbConnection,
    signal: tokio::sync::oneshot::Receiver<()>,
    growth_sub_rx: &mut UnboundedReceiver<Vec<u64>>,
    region: &str,
    pipelines: Vec<Pipeline>,
    bounds_rx: Option<oneshot::Receiver<RegionBounds>>,
) -> upstream_bindings::sdk::Result<()> {
    let exec = con.run_async();
    tokio::pin!(exec);
    tokio::pin!(signal);
    // Initial subscriptions run as a branch of this loop so the message loop
    // (`exec`) keeps being driven while we await their applied callbacks.
    let connect_start = std::time::Instant::now();
    let subscribing = subscribe_all(con, region, pipelines, bounds_rx);
    tokio::pin!(subscribing);
    let mut subscribed = false;
    // Cleared once the processor drops its sender so we stop polling a
    // permanently-ready `recv()` (which would otherwise busy-loop).
    let mut sub_open = true;
    loop {
        tokio::select! {
            biased;
            _ = &mut signal => {
                let _ = con.disconnect();
                return (&mut exec).await;
            }
            v = &mut exec => return v,
            res = &mut subscribing, if !subscribed => {
                subscribed = true;
                match res {
                    Ok(()) => {
                        info!("[{region}] all pipelines live");
                        gauge!(
                            "prism_initial_sync_last_duration_seconds",
                            "region" => region.to_string()
                        )
                        .set(connect_start.elapsed().as_secs_f64());
                    }
                    Err(e) => {
                        error!("[{region}] subscription error: {:?}", e);
                        let _ = con.disconnect();
                    }
                }
            }
            maybe = growth_sub_rx.recv(), if sub_open => {
                match maybe {
                    Some(entity_ids) => subscribe_growth_timers(con, region, entity_ids),
                    None => sub_open = false,
                }
            }
        }
    }
}

/// Open one batched `resource_growth_timer` subscription for the given resource
/// entity ids on the live connection (one `WHERE entity_id = …` query per id).
/// The resulting rows arrive through the cacheless channel like any other
/// update and are relayed by the processor. As soon as the subscription is
/// applied we unsubscribe: these timers are not expected to change, and we do
/// not want to keep many narrow subscriptions open.
fn subscribe_growth_timers(con: &DbConnection, region: &str, entity_ids: Vec<u64>) {
    if entity_ids.is_empty() {
        return;
    }
    let count = entity_ids.len();
    let queries: Vec<String> = entity_ids
        .into_iter()
        .map(|eid| format!("SELECT * FROM resource_growth_timer WHERE entity_id = {eid};"))
        .collect();

    // The applied callback needs the handle to unsubscribe, but the handle only
    // exists once `subscribe` returns. Stash it in a shared slot; the callback
    // runs on the connection's own message loop, strictly after we populate the
    // slot below, so there is no race.
    let slot = Arc::new(std::sync::Mutex::new(
        None::<upstream_bindings::region::SubscriptionHandle>,
    ));
    let slot_for_applied = slot.clone();
    let region_for_applied = region.to_string();
    let region_for_error = region.to_string();

    let handle = con
        .subscription_builder()
        .on_error(move |_ectx, e| {
            warn!(
                "[{}] growth-timer subscription error: {:?}",
                region_for_error, e
            );
        })
        .on_applied(move |_sub_ctx| {
            let Some(handle) = slot_for_applied.lock().unwrap().take() else {
                return;
            };
            if let Err(e) = handle.unsubscribe() {
                debug!(
                    "[{}] growth-timer unsubscribe failed: {:?}",
                    region_for_applied, e
                );
            }
        })
        .subscribe(queries);
    *slot.lock().unwrap() = Some(handle);
    debug!("[{region}] growth-timer subscription opened for {count} resource(s)");
}

/// Runs indefinitely on a timer.  Each interval it opens a fresh, short-lived
/// upstream connection, subscribes to the configured tables, waits for the
/// initial rows to arrive, serializes them and forwards to the dumper.
async fn run_dump_schedule(
    host: String,
    module_name: String,
    token: Option<String>,
    cfg: DumpScheduleConfig,
    dump_tx: Sender<DumpMsg>,
    shutdown: SharedShutdown,
    mut manual_trigger_rx: Option<broadcast::Receiver<()>>,
) {
    let schedule = match Schedule::from_str(&cfg.schedule) {
        Ok(s) => s,
        Err(e) => {
            error!(
                "[{}] dump: invalid cron expression {:?}: {}",
                module_name, cfg.schedule, e
            );
            return;
        }
    };

    // Validate configured tables against the supported set upfront, so we fail
    // fast rather than silently producing no output every run.
    let tables: Vec<(SupportedTable, &crate::config::DumpTableConfig)> = cfg
        .tables
        .iter()
        .filter_map(|t| match SupportedTable::from_name(&t.name) {
            Some(supported) => Some((supported, t)),
            None => {
                warn!(
                    "[{}] dump: table {:?} is not supported and will be skipped. \
                     Supported tables: {:?}",
                    module_name,
                    t.name,
                    SupportedTable::ALL
                        .iter()
                        .map(|s| s.as_str())
                        .collect::<Vec<_>>()
                );
                None
            }
        })
        .collect();

    if tables.is_empty() {
        warn!(
            "[{}] dump: no supported tables configured for schedule {:?}; task exiting",
            module_name, cfg.schedule
        );
        return;
    }

    let Some(shutdown_signal) = shutdown.lock().await.register() else {
        return;
    };
    tokio::pin!(shutdown_signal);

    loop {
        // Compute sleep duration until the next scheduled fire time.
        let delay = match schedule.upcoming(Utc).next() {
            Some(next) => (next - Utc::now()).to_std().unwrap_or(Duration::ZERO),
            None => {
                error!(
                    "[{}] dump: cron {:?} has no future occurrences",
                    module_name, cfg.schedule
                );
                return;
            }
        };
        let table_names: Vec<&str> = tables.iter().map(|(t, _)| t.as_str()).collect();

        debug!(
            "[{}] dumper for {:?} sleeping {:?}",
            module_name, table_names, delay
        );

        let triggered_by_manual_signal = match manual_trigger_rx.as_mut() {
            Some(rx) => tokio::select! {
                biased;
                _ = &mut shutdown_signal => return,
                _ = tokio::time::sleep(delay) => false,
                _ = wait_for_manual_trigger(rx) => true,
            },
            None => {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_signal => return,
                    _ = tokio::time::sleep(delay) => false,
                }
            }
        };

        if triggered_by_manual_signal {
            debug!(
                "[{}] dump: SIGUSR1 manual trigger received; running now for tables {:?}",
                module_name, table_names
            );
        }

        info!(
            "[{}] dump: starting scheduled dump for tables {:?}",
            module_name, table_names
        );

        // Open a short-lived connection purely for this dump.
        let dump_start = Arc::new(std::sync::Mutex::new(None::<std::time::Instant>));
        let dump_start_write = Arc::clone(&dump_start);
        let (cache_tx, mut cache_rx) = unbounded_channel::<DbUpdate>();
        let tables_for_connect = cfg.tables.clone();
        let module_for_log = module_name.clone();

        let mut builder = DbConnection::builder()
            .with_uri(&host)
            .with_database_name(&module_name);
        if let Some(token) = token.as_deref() {
            builder = builder.with_token(Some(token));
        }
        let built = builder
            .with_channel(cache_tx.clone())
            .on_connect(move |ctx, _id, _tok| {
                info!(
                    "[{}] dump: connected, subscribing to tables",
                    module_for_log
                );
                let queries: Vec<String> = tables_for_connect
                    .iter()
                    .map(|t| match &t.query {
                        Some(q) => q.to_string(),
                        None => format!("SELECT * FROM {};", t.name),
                    })
                    .collect();
                *dump_start_write.lock().unwrap() = Some(std::time::Instant::now());
                ctx.subscription_builder().subscribe(queries);
            })
            .on_disconnect(|_, _| {})
            .build();

        let con = match built {
            Ok(c) => c,
            Err(e) => {
                error!(
                    "[{}] dump: failed to build connection: {:?}",
                    module_name, e
                );
                continue;
            }
        };

        // Drive the dump connection in a background task; kill it via signal.
        let (signal_tx, signal_rx) = tokio::sync::oneshot::channel::<()>();
        let con_task = tokio::spawn(async move {
            let _ = con.run_until(signal_rx).await;
        });

        // Build a SupportedTable → config map for fast lookup during receive.
        let mut pending: hashbrown::HashMap<SupportedTable, &crate::config::DumpTableConfig> =
            tables.iter().map(|(t, cfg)| (*t, *cfg)).collect();
        let deadline = tokio::time::sleep(DUMP_TIMEOUT);
        tokio::pin!(deadline);

        // We only expect a single InitialSubscription message: one subscription covers
        // all queries, so all rows for all tables arrive in one update.  Wait for that
        // message, a timeout, or a shutdown signal — then fall through to teardown.
        tokio::select! {
            biased;
            _ = &mut shutdown_signal => {
                info!("[{}] dump: shutdown signal received, terminating dump", module_name);
            }
            _ = &mut deadline => {
                if !pending.is_empty() {
                    let names: Vec<&str> = pending.keys().map(|t| t.as_str()).collect();
                    warn!(
                        "[{}] dump: timed out waiting for tables {:?} (no rows?)",
                        module_name, names
                    );
                }
            }
            upd = cache_rx.recv() => {
                if let Some(upd) = upd {
                    if let Some(start) = *dump_start.lock().unwrap() {
                        gauge!(
                            "prism_dump_sync_last_duration_seconds",
                            "region" => module_name.clone()
                        )
                        .set(start.elapsed().as_secs_f64())
                    }
                    let arrived: Vec<SupportedTable> = pending
                        .keys()
                        .copied()
                        .filter(|t| table_extract::has_inserts(&upd, *t))
                        .collect();
                    for table in arrived {
                        let table_cfg = pending.remove(&table).unwrap();
                        let rows = table_extract::extract_rows_json(&upd, table);
                        info!(
                            "[{}] dump: {} rows received for table '{}'",
                            module_name,
                            rows.len(),
                            table.as_str()
                        );
                        let msg = DumpMsg {
                            module_name: module_name.clone(),
                            table_name: table.as_str().to_string(),
                            output_folder: table_cfg.output_folder.clone(),
                            output_file: table_cfg.output_file.clone(),
                            rows,
                        };
                        if let Err(e) = dump_tx.try_send(msg) {
                            warn!("[{}] dump: channel send failed: {:?}", module_name, e);
                        }
                    }
                    if !pending.is_empty() {
                        let names: Vec<&str> = pending.keys().map(|t| t.as_str()).collect();
                        info!("[{}] dump: subscription received with no rows for tables: {:?}", module_name, names);
                    }
                }
            }
        }

        // Tear down the dump connection.
        let _ = signal_tx.send(());
        let _ = con_task.await;

        // Exit early if shutdown was triggered.
        if shutdown.lock().await.register().is_none() {
            return;
        }
    }
}

async fn wait_for_manual_trigger(rx: &mut broadcast::Receiver<()>) {
    loop {
        match rx.recv().await {
            Ok(()) => return,
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(
                    "[dump] SIGUSR1 trigger lagged by {} signal(s); running immediately",
                    skipped
                );
                return;
            }
            // Sender lifetime is tied to upstream::run_all(); if closed, disable trigger wakeups.
            Err(broadcast::error::RecvError::Closed) => {
                std::future::pending::<()>().await;
            }
        }
    }
}
