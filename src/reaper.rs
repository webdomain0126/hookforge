use std::time::Duration;

use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::store::PgStore;

/// Every 10 seconds, puts stuck 'delivering' messages back to 'pending'.
/// Stops cleanly when shutdown starts.
pub async fn run(store: PgStore, shutdown: CancellationToken) {
    info!("reaper started");

    // Ticks every 10 seconds, no matter how long each check takes.
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        // Wait for the next tick, or stop if shutdown starts.
        tokio::select! {
            _ = tick.tick() => {}
            _ = shutdown.cancelled() => {
                info!("reaper stopped");
                return;
            }
        }

        match store.reap_stuck().await {
            Ok(0) => {}
            Ok(recovered) => warn!(recovered, "reaper recovered stuck deliveries"),
            Err(e) => error!(error = %e, "reaper query failed"),
        }
    }
}