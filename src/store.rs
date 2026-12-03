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

/// One API key as `list-keys` shows it (never the key itself).
#[derive(Debug, sqlx::FromRow)]
pub struct ApiKeyInfo {
    pub id: Uuid,
    pub name: String,
    pub key_prefix: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub revoked_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Why saving a new event can fail.
#[derive(Debug)]
pub enum CreateDeliveryError {
    /// The endpoint does not exist, or belongs to another API key.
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

    /// Saves a new endpoint, owned by the API key that created it, and returns its id.
    pub async fn create_endpoint(
        &self,
        api_key_id: Uuid,
        new: &NewEndpoint,
    ) -> Result<Uuid, sqlx::Error> {
        sqlx::query_scalar(
            "INSERT INTO endpoints (url, secret, max_per_second, api_key_id)
             VALUES ($1, $2, $3, $4)
             RETURNING id",
        )
        .bind(&new.url)
        .bind(&new.secret)
        .bind(new.max_per_second as i32)
        .bind(api_key_id)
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

    /// Saves a new delivery as 'pending' and returns its id. The endpoint must
    /// belong to the caller's API key: someone else's endpoint is "not found",
    /// exactly like one that does not exist, so ids cannot be probed.
    pub async fn create_delivery(
        &self,
        api_key_id: Uuid,
        endpoint_id: Uuid,
        payload: &Value,
    ) -> Result<Uuid, CreateDeliveryError> {
        sqlx::query_scalar(
            "INSERT INTO deliveries (endpoint_id, payload)
             SELECT id, $3 FROM endpoints
             WHERE id = $1 AND api_key_id = $2
             RETURNING id",
        )
        .bind(endpoint_id)
        .bind(api_key_id)
        .bind(payload)
        .fetch_optional(&self.pool)
        .await
        .map_err(CreateDeliveryError::Database)?
        .ok_or(CreateDeliveryError::EndpointNotFound)
    }

    // ---------- API keys ----------

    /// Saves a new key (its hash and prefix, never the key) and returns its id.
    pub async fn create_api_key(&self, name: &str, prefix: &str, hash: &str) -> Result<Uuid, sqlx::Error> {
        sqlx::query_scalar(
            "INSERT INTO api_keys (name, key_prefix, key_hash) VALUES ($1, $2, $3) RETURNING id",
        )
        .bind(name)
        .bind(prefix)
        .bind(hash)
        .fetch_one(&self.pool)
        .await
    }

    /// The id of the active (not revoked) key with this hash, if any.
    pub async fn find_api_key(&self, hash: &str) -> Result<Option<Uuid>, sqlx::Error> {
        sqlx::query_scalar("SELECT id FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL")
            .bind(hash)
            .fetch_optional(&self.pool)
            .await
    }

    /// Every key, newest first, for `list-keys`.
    pub async fn list_api_keys(&self) -> Result<Vec<ApiKeyInfo>, sqlx::Error> {
        sqlx::query_as::<_, ApiKeyInfo>(
            "SELECT id, name, key_prefix, created_at, revoked_at FROM api_keys ORDER BY created_at DESC",
        )
        .fetch_all(&self.pool)
        .await
    }

    /// Blocks a key immediately. Returns false if there is no such active key.
    pub async fn revoke_api_key(&self, id: Uuid) -> Result<bool, sqlx::Error> {
        sqlx::query("UPDATE api_keys SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL")
            .bind(id)
            .execute(&self.pool)
            .await
            .map(|r| r.rows_affected() > 0)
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

    // ---------- Writes after a claim ----------
    //
    // Every write below is "fenced": it only changes the row if this worker still
    // owns it, i.e. the row is still 'delivering' with the attempts number this
    // worker claimed. If the lease expired and another worker re-claimed the row,
    // attempts has moved on, nothing is updated, and the method returns false.

    /// Gives a claimed delivery back for 1 second later, without counting an attempt.
    pub async fn release(&self, id: Uuid, attempt: i32) -> Result<bool, sqlx::Error> {
        sqlx::query(
            "UPDATE deliveries
             SET status = 'pending', attempts = attempts - 1, locked_until = NULL,
                 next_attempt_at = now() + interval '1 second'
             WHERE id = $1 AND status = 'delivering' AND attempts = $2",
        )
        .bind(id)
        .bind(attempt)
        .execute(&self.pool)
        .await
        .map(|r| r.rows_affected() > 0)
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
    pub async fn mark_delivered(&self, id: Uuid, attempt: i32) -> Result<bool, sqlx::Error> {
        sqlx::query(
            "UPDATE deliveries SET status = 'delivered', locked_until = NULL
             WHERE id = $1 AND status = 'delivering' AND attempts = $2",
        )
        .bind(id)
        .bind(attempt)
        .execute(&self.pool)
        .await
        .map(|r| r.rows_affected() > 0)
    }

    /// The delivery will never succeed.
    pub async fn mark_dead(&self, id: Uuid, attempt: i32) -> Result<bool, sqlx::Error> {
        sqlx::query(
            "UPDATE deliveries SET status = 'dead', locked_until = NULL
             WHERE id = $1 AND status = 'delivering' AND attempts = $2",
        )
        .bind(id)
        .bind(attempt)
        .execute(&self.pool)
        .await
        .map(|r| r.rows_affected() > 0)
    }

    /// Try again after `wait`.
    pub async fn schedule_retry(
        &self,
        id: Uuid,
        attempt: i32,
        wait: Duration,
    ) -> Result<bool, sqlx::Error> {
        sqlx::query(
            "UPDATE deliveries
             SET status = 'pending', locked_until = NULL,
                 next_attempt_at = now() + make_interval(secs => $3)
             WHERE id = $1 AND status = 'delivering' AND attempts = $2",
        )
        .bind(id)
        .bind(attempt)
        .bind(wait.as_secs_f64())
        .execute(&self.pool)
        .await
        .map(|r| r.rows_affected() > 0)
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
#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    /// Connects to DATABASE_URL and applies migrations. Returns None (test skipped)
    /// when no database is configured, so `cargo test` still works without one.
    async fn test_store() -> Option<PgStore> {
        let url = std::env::var("DATABASE_URL").ok()?;
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .connect(&url)
            .await
            .ok()?;
        sqlx::migrate!().run(&pool).await.expect("migrations failed");
        Some(PgStore::new(pool))
    }

    /// Claims jobs until it gets the one we want (other rows may exist).
    async fn claim(store: &PgStore, id: Uuid) -> Job {
        for _ in 0..100 {
            if let Some(job) = store.claim_next().await.unwrap()
                && job.id == id
            {
                return job;
            }
        }
        panic!("could not claim delivery {id}");
    }

    #[tokio::test]
    async fn stale_worker_cannot_overwrite_after_lease_is_lost() {
        let Some(store) = test_store().await else {
            eprintln!("skipped: DATABASE_URL not set");
            return;
        };

        let key = crate::apikey::generate();
        let key_id = store.create_api_key("test", &key.prefix, &key.hash).await.unwrap();
        let endpoint = store
            .create_endpoint(key_id, &NewEndpoint {
                url: "https://example.com/hook".to_string(),
                secret: "0123456789abcdef".to_string(),
                max_per_second: 5,
            })
            .await
            .unwrap();
        let id = store
            .create_delivery(key_id, endpoint, &serde_json::json!({ "test": "fencing" }))
            .await
            .unwrap();

        // Worker A claims it (attempt 1)...
        let a = claim(&store, id).await;
        assert_eq!(a.attempts, 1);

        // ...then stalls past its lease. The reaper puts the row back.
        sqlx::query("UPDATE deliveries SET locked_until = now() - interval '1 second' WHERE id = $1")
            .bind(id)
            .execute(&store.pool)
            .await
            .unwrap();
        assert!(store.reap_stuck().await.unwrap() >= 1);

        // Worker B claims it again (attempt 2).
        let b = claim(&store, id).await;
        assert_eq!(b.attempts, 2);

        // Worker A wakes up: every write with its old ticket is refused.
        assert!(!store.mark_delivered(id, a.attempts).await.unwrap());
        assert!(!store.mark_dead(id, a.attempts).await.unwrap());
        assert!(!store.schedule_retry(id, a.attempts, Duration::from_secs(30)).await.unwrap());
        assert!(!store.release(id, a.attempts).await.unwrap());

        // Worker B, the current owner, can still finish the job.
        assert!(store.mark_delivered(id, b.attempts).await.unwrap());

        let status: String = sqlx::query_scalar("SELECT status FROM deliveries WHERE id = $1")
            .bind(id)
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(status, "delivered");
    }

    #[tokio::test]
    async fn a_key_cannot_use_another_keys_endpoint() {
        let Some(store) = test_store().await else {
            eprintln!("skipped: DATABASE_URL not set");
            return;
        };

        let a = crate::apikey::generate();
        let b = crate::apikey::generate();
        let key_a = store.create_api_key("shop a", &a.prefix, &a.hash).await.unwrap();
        let key_b = store.create_api_key("shop b", &b.prefix, &b.hash).await.unwrap();

        let endpoint_of_a = store
            .create_endpoint(key_a, &NewEndpoint {
                url: "https://example.com/a".to_string(),
                secret: "0123456789abcdef".to_string(),
                max_per_second: 5,
            })
            .await
            .unwrap();

        // Shop B sends an event to Shop A's endpoint: treated as not found.
        let stolen = store
            .create_delivery(key_b, endpoint_of_a, &serde_json::json!({ "x": 1 }))
            .await;
        assert!(matches!(stolen, Err(CreateDeliveryError::EndpointNotFound)));

        // Shop A, the owner, can.
        assert!(store
            .create_delivery(key_a, endpoint_of_a, &serde_json::json!({ "x": 1 }))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn revoked_key_is_no_longer_found() {
        let Some(store) = test_store().await else {
            eprintln!("skipped: DATABASE_URL not set");
            return;
        };

        let k = crate::apikey::generate();
        let id = store.create_api_key("to revoke", &k.prefix, &k.hash).await.unwrap();

        assert_eq!(store.find_api_key(&k.hash).await.unwrap(), Some(id));
        assert!(store.revoke_api_key(id).await.unwrap());
        assert_eq!(store.find_api_key(&k.hash).await.unwrap(), None);
        // Revoking twice reports that there was nothing left to revoke.
        assert!(!store.revoke_api_key(id).await.unwrap());
    }
}
