use std::time::Duration;

use sqlx::PgPool;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// Every 10 seconds, puts stuck 'delivering' messages back to 'pending'.
/// Stops cleanly when shutdown starts.
pub async fn run(pool: PgPool, shutdown: CancellationToken) {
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

        let result = sqlx::query(
            "UPDATE deliveries
             SET status = 'pending', locked_until = NULL
             WHERE status = 'delivering'
               AND (locked_until IS NULL OR locked_until < now())",
        )
        .execute(&pool)
        .await;

        match result {
            Ok(r) if r.rows_affected() > 0 => {
                warn!(recovered = r.rows_affected(), "reaper recovered stuck deliveries");
            }
            Ok(_) => {}
            Err(e) => error!(error = %e, "reaper query failed"),
        }
    }
}