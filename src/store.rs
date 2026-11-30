//! All database access lives here (the DAO). The rest of HookForge asks
//! these methods instead of writing SQL itself.

use std::time::Duration;

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::endpoint::NewEndpoint;

/// One claimed delivery, ready to send. SQLx fills it by column name.
#[derive(Debug, sqlx::FromRow)]
pub struct Job {
    pub id: Uuid,
    pub attempts: i32,
    pub endpoint_id: Uuid,
    pub url: String,
    pub secret: String,
    pub max_per_second: i32,
    pub payload: Value,
}

/// Why saving a new event can fail.
#[derive(Debug)]
pub enum CreateDeliveryError {
    /// The endpoint id does not exist.
    EndpointNotFound,
    /// Any other database problem.
    Database(sqlx::Error),
}

/// The storekeeper: one place for every SQL query.
#[derive(Clone)]
pub struct PgStore {
    pool: PgPool,
}

impl PgStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    // ---------- Endpoints ----------

    /// Saves a new endpoint and returns its id.
    pub async fn create_endpoint(&self, new: &NewEndpoint) -> Result<Uuid, sqlx::Error> {
        sqlx::query_scalar(
            "INSERT INTO endpoints (url, secret, max_per_second)
             VALUES ($1, $2, $3)
             RETURNING id",
        )
        .bind(&new.url)
        .bind(&new.secret)
        .bind(new.max_per_second as i32)
        .fetch_one(&self.pool)
        .await
    }

    // ---------- Deliveries: API side ----------

    /// How many deliveries are waiting to be sent.
    pub async fn count_pending(&self) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT count(*) FROM deliveries WHERE status = 'pending'")
            .fetch_one(&self.pool)
            .await
    }

    /// Saves a new delivery as 'pending' and returns its id.
    pub async fn create_delivery(
        &self,
        endpoint_id: Uuid,
        payload: &Value,
    ) -> Result<Uuid, CreateDeliveryError> {
        sqlx::query_scalar(
            "INSERT INTO deliveries (endpoint_id, payload)
             VALUES ($1, $2)
             RETURNING id",
        )
        .bind(endpoint_id)
        .bind(payload)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| {
            let missing_endpoint = e
                .as_database_error()
                .map(|d| d.is_foreign_key_violation())
                .unwrap_or(false);

            if missing_endpoint {
                CreateDeliveryError::EndpointNotFound
            } else {
                CreateDeliveryError::Database(e)
            }
        })
    }

    // ---------- Deliveries: worker side ----------

    /// Claims one due delivery (no other worker can take it) with a 60-second lease.
    pub async fn claim_next(&self) -> Result<Option<Job>, sqlx::Error> {
        sqlx::query_as::<_, Job>(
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
        .fetch_optional(&self.pool)
        .await
    }

    /// Gives a claimed delivery back for 1 second later, without counting an attempt.
    pub async fn release(&self, id: Uuid) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE deliveries
             SET status = 'pending', attempts = attempts - 1, locked_until = NULL,
                 next_attempt_at = now() + interval '1 second'
             WHERE id = $1",
        )
        .bind(id)
        .execute(&self.pool)
        .await
        .map(|_| ())
    }

    /// Writes one line in the attempt log.
    pub async fn record_attempt(
        &self,
        id: Uuid,
        attempt: i32,
        status_code: Option<i32>,
        error: Option<&str>,
        duration_ms: i32,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, duration_ms)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(id)
        .bind(attempt)
        .bind(status_code)
        .bind(error)
        .bind(duration_ms)
        .execute(&self.pool)
        .await
        .map(|_| ())
    }

    /// The delivery succeeded.
    pub async fn mark_delivered(&self, id: Uuid) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE deliveries SET status = 'delivered' WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map(|_| ())
    }

    /// The delivery will never succeed.
    pub async fn mark_dead(&self, id: Uuid) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE deliveries SET status = 'dead' WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map(|_| ())
    }

    /// Try again after `wait`.
    pub async fn schedule_retry(&self, id: Uuid, wait: Duration) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE deliveries
             SET status = 'pending', next_attempt_at = now() + make_interval(secs => $2)
             WHERE id = $1",
        )
        .bind(id)
        .bind(wait.as_secs_f64())
        .execute(&self.pool)
        .await
        .map(|_| ())
    }

    // ---------- Reaper ----------

    /// Puts deliveries with an expired lease back to 'pending'. Returns how many.
    pub async fn reap_stuck(&self) -> Result<u64, sqlx::Error> {
        sqlx::query(
            "UPDATE deliveries
             SET status = 'pending', locked_until = NULL
             WHERE status = 'delivering'
               AND (locked_until IS NULL OR locked_until < now())",
        )
        .execute(&self.pool)
        .await
        .map(|r| r.rows_affected())
    }
}