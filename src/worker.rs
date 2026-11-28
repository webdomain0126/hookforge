use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use sqlx::PgPool;
use tokio::sync::{watch, Notify};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::{ratelimit::RateLimiter, retry, signature};

/// When there is no work, check again at least this often (for scheduled retries).
const IDLE_POLL: Duration = Duration::from_secs(5);

/// One claimed delivery, ready to send.
struct Job {
    id: Uuid,
    attempts: i32,
    endpoint_id: Uuid,
    url: String,
    secret: String,
    max_per_second: i32,
    payload: Value,
}

/// Runs until shutdown: claim one pending delivery, send it, repeat.
pub async fn run(
    worker_id: u32,
    pool: PgPool,
    limiter: Arc<RateLimiter>,
    wake: Arc<Notify>,
    mut shutdown: watch::Receiver<bool>,
) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("could not build HTTP client");

    info!(worker_id, "worker started");

    loop {
        if *shutdown.borrow() {
            info!(worker_id, "worker stopped");
            return;
        }

        match claim_one(&pool).await {
            Ok(Some(job)) => {
                // Too many sends to this endpoint this second? Put it back for later.
                if !limiter.try_acquire(job.endpoint_id, job.max_per_second as u32) {
                    release(&pool, job.id).await;
                    info!(
                        delivery_id = %job.id,
                        endpoint_id = %job.endpoint_id,
                        "rate limited, retry in 1s"
                    );
                    continue;
                }

                info!(worker_id, delivery_id = %job.id, attempt = job.attempts, "delivery claimed");
                deliver(&pool, &client, job).await;
            }
            Ok(None) => {
                // Nothing to do right now. Sleep until one of these happens:
                // the doorbell rings (new event), shutdown starts, or 5 seconds pass.
                tokio::select! {
                    _ = wake.notified() => {}
                    _ = shutdown.changed() => {}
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

/// Finds one due delivery and marks it 'delivering' so no other worker takes it.
async fn claim_one(pool: &PgPool) -> Result<Option<Job>, sqlx::Error> {
    let row: Option<(Uuid, i32, Uuid, String, String, i32, Value)> = sqlx::query_as(
        "WITH next AS (
             SELECT id FROM deliveries
             WHERE status = 'pending' AND next_attempt_at <= now()
             ORDER BY next_attempt_at
             LIMIT 1
             FOR UPDATE SKIP LOCKED
         )
         UPDATE deliveries d
         SET status = 'delivering', attempts = d.attempts + 1,
             locked_until = now() + interval '60 seconds'
         FROM next, endpoints e
         WHERE d.id = next.id AND e.id = d.endpoint_id
         RETURNING d.id, d.attempts, d.endpoint_id, e.url, e.secret, e.max_per_second, d.payload",
    )
    .fetch_optional(pool)
    .await?;

    Ok(row.map(
        |(id, attempts, endpoint_id, url, secret, max_per_second, payload)| Job {
            id,
            attempts,
            endpoint_id,
            url,
            secret,
            max_per_second,
            payload,
        },
    ))
}

/// Gives a claimed delivery back without counting it as an attempt.
async fn release(pool: &PgPool, id: Uuid) {
    if let Err(e) = sqlx::query(
        "UPDATE deliveries
         SET status = 'pending', attempts = attempts - 1, locked_until = NULL,
             next_attempt_at = now() + interval '1 second'
         WHERE id = $1",
    )
    .bind(id)
    .execute(pool)
    .await
    {
        error!(delivery_id = %id, error = %e, "could not release delivery");
    }
}

/// A delivery that can never succeed: record why and mark it dead,
/// instead of crashing the whole service.
async fn mark_dead(pool: &PgPool, job: &Job, reason: &str) {
    if let Err(e) = sqlx::query(
        "INSERT INTO delivery_attempts (delivery_id, attempt, error, duration_ms)
         VALUES ($1, $2, $3, 0)",
    )
    .bind(job.id)
    .bind(job.attempts)
    .bind(reason)
    .execute(pool)
    .await
    {
        error!(delivery_id = %job.id, error = %e, "could not log attempt");
    }

    if let Err(e) = sqlx::query("UPDATE deliveries SET status = 'dead' WHERE id = $1")
        .bind(job.id)
        .execute(pool)
        .await
    {
        error!(delivery_id = %job.id, error = %e, "could not mark delivery dead");
    }

    error!(delivery_id = %job.id, reason, "delivery dead");
}

/// Signs and sends the payload, logs the attempt, and decides what happens next.
async fn deliver(pool: &PgPool, client: &reqwest::Client, job: Job) {
    // 1. Prepare the body and signature. If either fails, only THIS delivery dies.
    let Ok(body) = serde_json::to_vec(&job.payload) else {
        mark_dead(pool, &job, "payload could not be turned into JSON").await;
        return;
    };

    let timestamp = chrono::Utc::now().timestamp();

    let Some(sig) = signature::sign(&job.secret, timestamp, &body) else {
        mark_dead(pool, &job, "payload could not be signed").await;
        return;
    };

    // 2. Send it, and time how long it takes.
    let started = Instant::now();
    let result = client
        .post(&job.url)
        .header("Content-Type", "application/json")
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
            let error = if ok { None } else { Some(format!("HTTP {code}")) };
            (ok, Some(code), error)
        }
        Err(e) => (false, None, Some(e.to_string())),
    };

    // 4. Write it in the attempt log.
    if let Err(e) = sqlx::query(
        "INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, duration_ms)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(job.id)
    .bind(job.attempts)
    .bind(status_code)
    .bind(&error)
    .bind(duration_ms)
    .execute(pool)
    .await
    {
        error!(delivery_id = %job.id, error = %e, "could not log attempt");
    }

    // 5. Delivered, dead, or retry later? Log it with all the details.
    let update = if ok {
        info!(
            delivery_id = %job.id,
            attempt = job.attempts,
            status_code = ?status_code,
            duration_ms,
            "delivered"
        );
        sqlx::query("UPDATE deliveries SET status = 'delivered' WHERE id = $1").bind(job.id)
    } else if retry::after_failure(job.attempts).is_terminal() {
        error!(
            delivery_id = %job.id,
            attempts = job.attempts,
            error = ?error,
            "delivery dead after max attempts"
        );
        sqlx::query("UPDATE deliveries SET status = 'dead' WHERE id = $1").bind(job.id)
    } else {
        let wait = retry::backoff(job.attempts);
        warn!(
            delivery_id = %job.id,
            attempt = job.attempts,
            error = ?error,
            retry_in_secs = wait.as_secs(),
            "delivery failed, will retry"
        );
        sqlx::query(
            "UPDATE deliveries
             SET status = 'pending', next_attempt_at = now() + make_interval(secs => $2)
             WHERE id = $1",
        )
        .bind(job.id)
        .bind(wait.as_secs() as f64)
    };

    if let Err(e) = update.execute(pool).await {
        error!(delivery_id = %job.id, error = %e, "could not update delivery");
    }
}