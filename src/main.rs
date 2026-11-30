mod delivery;
mod endpoint;
mod ratelimit;
mod reaper;
mod retry;
mod signature;
mod worker;

use std::sync::Arc;

use axum::{
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tokio::sync::{watch, Notify};
use tracing::{error, info, warn};
use uuid::Uuid;

use endpoint::NewEndpoint;
use ratelimit::RateLimiter;

/// The biggest event payload we accept (64 KB).
const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

/// The biggest whole request we read at all (80 KB). Bigger requests are
/// rejected before their body is read, protecting the server's memory.
const MAX_BODY_BYTES: usize = 80 * 1024;

/// If this many deliveries are already waiting, new events get "503 too busy".
const MAX_PENDING: i64 = 10_000;

/// Where the API listens if HOOKFORGE_ADDR is not set.
const DEFAULT_ADDR: &str = "127.0.0.1:3000";

/// Everything the API handlers need.
#[derive(Clone)]
struct AppState {
    pool: PgPool,
    /// The doorbell: rung after each new event, so a sleeping worker wakes up.
    wake: Arc<Notify>,
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    // Turn on structured logging: time, level and details on every line.
    tracing_subscriber::fmt::init();

    let database_url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set");

    // The address comes from the environment, with a safe default.
    let addr = std::env::var("HOOKFORGE_ADDR").unwrap_or_else(|_| DEFAULT_ADDR.to_string());

    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&database_url)
        .await
        .expect("could not connect to PostgreSQL");

    // A switch every background task watches. false = keep working, true = stop.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // One rate limiter and one doorbell, shared by all workers.
    let limiter = Arc::new(RateLimiter::new());
    let wake = Arc::new(Notify::new());

    let mut tasks = Vec::new();
    for worker_id in 1..=4 {
        tasks.push(tokio::spawn(worker::run(
            worker_id,
            pool.clone(),
            limiter.clone(),
            wake.clone(),
            shutdown_rx.clone(),
        )));
    }
    tasks.push(tokio::spawn(reaper::run(pool.clone(), shutdown_rx.clone())));

    let state = AppState { pool, wake };

    let app = Router::new()
        .route("/health", get(health))
        .route("/endpoints", post(create_endpoint))
        .route("/events", post(create_event))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("could not bind the server address");

    info!(address = %addr, "HookForge listening");

    // Run until Ctrl + C (or SIGTERM from Docker) arrives.
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server error");

    // Flip the switch, then wait for every worker AND the reaper to finish.
    let _ = shutdown_tx.send(true);
    for t in tasks {
        let _ = t.await;
    }

    info!("all background tasks stopped, bye");
}

/// Waits for Ctrl + C, or SIGTERM (what Docker sends when stopping a container).
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("could not listen for Ctrl+C");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("could not listen for SIGTERM")
            .recv()
            .await;
    };

    // Windows has no SIGTERM, so here we only wait for Ctrl + C.
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }

    info!("shutting down: finishing current deliveries");
}

async fn health() -> &'static str {
    "ok"
}

type ApiResult = Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)>;

fn api_error(status: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
    (status, Json(json!({ "error": message })))
}

async fn create_endpoint(
    State(state): State<AppState>,
    Json(new): Json<NewEndpoint>,
) -> ApiResult {
    if let Err(e) = new.validate() {
        warn!(reason = %e, "endpoint rejected");
        return Err(api_error(StatusCode::BAD_REQUEST, &e.to_string()));
    }

    // One value comes back (the new id), so query_scalar gives it directly.
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO endpoints (url, secret, max_per_second)
         VALUES ($1, $2, $3)
         RETURNING id",
    )
    .bind(&new.url)
    .bind(&new.secret)
    .bind(new.max_per_second as i32)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| {
        error!(error = %e, "database error while saving endpoint");
        api_error(StatusCode::INTERNAL_SERVER_ERROR, "database error")
    })?;

    info!(endpoint_id = %id, url = %new.url, "endpoint registered");
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

/// What an app sends when it wants a message delivered.
#[derive(Deserialize)]
struct NewEvent {
    endpoint_id: Uuid,
    payload: Value,
}

async fn create_event(
    State(state): State<AppState>,
    Json(event): Json<NewEvent>,
) -> ApiResult {
    // 1. Too big? Reject it before it reaches the database.
    let size = event.payload.to_string().len();
    if size > MAX_PAYLOAD_BYTES {
        warn!(endpoint_id = %event.endpoint_id, size, "event rejected: payload too large");
        return Err(api_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload must be at most 64 KB",
        ));
    }

    // 2. Too busy? Ask the sender to try again later.
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM deliveries WHERE status = 'pending'")
            .fetch_one(&state.pool)
            .await
            .map_err(|e| {
                error!(error = %e, "database error while counting pending deliveries");
                api_error(StatusCode::INTERNAL_SERVER_ERROR, "database error")
            })?;

    if pending >= MAX_PENDING {
        warn!(pending, "event rejected: too many pending deliveries");
        return Err(api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "too many pending deliveries, try again later",
        ));
    }

    // 3. Save it.
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO deliveries (endpoint_id, payload)
         VALUES ($1, $2)
         RETURNING id",
    )
    .bind(event.endpoint_id)
    .bind(&event.payload)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| {
        let missing_endpoint = e
            .as_database_error()
            .map(|d| d.is_foreign_key_violation())
            .unwrap_or(false);

        if missing_endpoint {
            warn!(endpoint_id = %event.endpoint_id, "event rejected: endpoint not found");
            api_error(StatusCode::NOT_FOUND, "endpoint not found")
        } else {
            error!(error = %e, "database error while saving event");
            api_error(StatusCode::INTERNAL_SERVER_ERROR, "database error")
        }
    })?;

    // 4. Ring the doorbell, so a sleeping worker picks it up right away.
    state.wake.notify_one();

    info!(delivery_id = %id, endpoint_id = %event.endpoint_id, size, "event accepted");
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "delivery_id": id, "status": "pending" })),
    ))
}