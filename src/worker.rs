use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::store::{Job, PgStore};
use crate::{net, ratelimit::RateLimiter, retry, signature};

/// When there is no work, check again at least this often (for scheduled retries).
const IDLE_POLL: Duration = Duration::from_secs(5);

/// Runs until shutdown: claim one pending delivery, send it, repeat.
pub async fn run(
    worker_id: u32,
    store: PgStore,
    limiter: Arc<RateLimiter>,
    wake: Arc<Notify>,
    shutdown: CancellationToken,
) {
    // Public addresses only, no redirects (SSRF protection).
    let client = net::http_client(Duration::from_secs(10));

    info!(worker_id, "worker started");

    loop {
        if shutdown.is_cancelled() {
            info!(worker_id, "worker stopped");
            return;
        }

        match store.claim_next().await {
            Ok(Some(job)) => {
                // Too many sends to this endpoint this second? Put it back for later.
                if !limiter.try_acquire(job.endpoint_id, job.max_per_second as u32) {
                    match store.release(job.id, job.attempts).await {
                        Ok(true) => {}
                        Ok(false) => lease_lost(&job),
                        Err(e) => {
                            error!(delivery_id = %job.id, error = %e, "could not release delivery")
                        }
                    }
                    info!(
                        delivery_id = %job.id,
                        endpoint_id = %job.endpoint_id,
                        "rate limited, retry in 1s"
                    );
                    continue;
                }

                info!(worker_id, delivery_id = %job.id, attempt = job.attempts, "delivery claimed");
                deliver(&store, &client, job).await;
            }
            Ok(None) => {
                // Nothing to do right now. Sleep until one of these happens:
                // the doorbell rings (new event), shutdown starts, or 5 seconds pass.
                tokio::select! {
                    _ = wake.notified() => {}
                    _ = shutdown.cancelled() => {}
                    _ = tokio::time::sleep(IDLE_POLL) => {}
                }
            }
            Err(e) => {
                error!(worker_id, error = %e, "claim failed");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// A delivery that can never succeed: record why and mark it dead,
/// instead of crashing the whole service.
async fn give_up(store: &PgStore, job: &Job, reason: &str) {
    if let Err(e) = store.record_attempt(job.id, job.attempts, None, Some(reason), 0).await {
        error!(delivery_id = %job.id, error = %e, "could not log attempt");
    }
    match store.mark_dead(job.id, job.attempts).await {
        Ok(true) => {}
        Ok(false) => lease_lost(job),
        Err(e) => error!(delivery_id = %job.id, error = %e, "could not mark delivery dead"),
    }
    error!(delivery_id = %job.id, reason, "delivery dead");
}

/// Signs and sends the payload, logs the attempt, and decides what happens next.
async fn deliver(store: &PgStore, client: &reqwest::Client, job: Job) {
    // 1. Prepare the body and signature. If either fails, only THIS delivery dies.
    let Ok(body) = serde_json::to_vec(&job.payload) else {
        give_up(store, &job, "payload could not be turned into JSON").await;
        return;
    };

    // Endpoints saved before the SSRF check existed are checked here too.
    if net::check_url(&job.url).is_err() {
        give_up(store, &job, "blocked: url is not allowed (must be a public https address)").await;
        return;
    }

    let timestamp = chrono::Utc::now().timestamp();

    let Some(sig) = signature::sign(&job.secret, timestamp, &body) else {
        give_up(store, &job, "payload could not be signed").await;
        return;
    };

    // 2. Send it, and time how long it takes.
    let started = Instant::now();
    let result = client
        .post(&job.url)
        .header("Content-Type", "application/json")
        // Same id on every retry, so receivers can drop duplicates.
        .header("X-HookForge-Delivery", job.id.to_string())
        .header("X-HookForge-Timestamp", timestamp.to_string())
        .header("X-HookForge-Signature", format!("v1={sig}"))
        .body(body)
        .send()
        .await;
    let duration_ms = started.elapsed().as_millis() as i32;

    // 3. Work out what happened.
    let (ok, status_code, error): (bool, Option<i32>, Option<String>) = match result {
        Ok(resp) => {
            let code = resp.status().as_u16() as i32;
            let ok = resp.status().is_success();
            let error = if ok {
                None
            } else if resp.status().is_redirection() {
                Some(format!("HTTP {code} (redirects are not followed)"))
            } else {
                Some(format!("HTTP {code}"))
            };
            (ok, Some(code), error)
        }
        Err(e) => (false, None, Some(error_chain(&e))),
    };

    // 4. Write it in the attempt log.
    if let Err(e) = store
        .record_attempt(job.id, job.attempts, status_code, error.as_deref(), duration_ms)
        .await
    {
        error!(delivery_id = %job.id, error = %e, "could not log attempt");
    }

    // 5. Delivered, dead, or retry later?
    let saved = if ok {
        info!(
            delivery_id = %job.id,
            attempt = job.attempts,
            status_code = ?status_code,
            duration_ms,
            "delivered"
        );
        store.mark_delivered(job.id, job.attempts).await
    } else if retry::after_failure(job.attempts).is_terminal() {
        error!(
            delivery_id = %job.id,
            attempts = job.attempts,
            error = ?error,
            "delivery dead after max attempts"
        );
        store.mark_dead(job.id, job.attempts).await
    } else {
        let wait = retry::backoff(job.attempts);
        warn!(
            delivery_id = %job.id,
            attempt = job.attempts,
            error = ?error,
            retry_in_secs = wait.as_secs(),
            "delivery failed, will retry"
        );
        store.schedule_retry(job.id, job.attempts, wait).await
    };

    match saved {
        Ok(true) => {}
        Ok(false) => lease_lost(&job),
        Err(e) => error!(delivery_id = %job.id, error = %e, "could not update delivery"),
    }
}

/// Our lease expired and another worker owns this delivery now.
/// Its result wins; ours is dropped so we never overwrite it.
fn lease_lost(job: &Job) {
    warn!(
        delivery_id = %job.id,
        attempt = job.attempts,
        "lease lost: another worker took over this delivery, result dropped"
    );
}

/// The full error message, including the cause (for example "blocked: ...").
fn error_chain(e: &dyn std::error::Error) -> String {
    let mut msg = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        msg.push_str(": ");
        msg.push_str(&cause.to_string());
        source = cause.source();
    }
    msg
}
