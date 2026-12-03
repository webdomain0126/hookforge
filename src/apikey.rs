//! API keys: creating them and checking them.
//!
//! A key looks like `hf_` + 64 hex characters (32 random bytes, so it cannot be
//! guessed). The customer sees the full key once. HookForge stores only its
//! SHA-256 hash and a short prefix for recognising it in `list-keys`.
//!
//! A plain SHA-256 is enough here (unlike passwords) because the key is long
//! and random: there is no small set of likely keys to try.

use axum::{
    extract::{FromRef, FromRequestParts},
    http::{header::AUTHORIZATION, request::Parts, StatusCode},
    Json,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tracing::{error, warn};
use uuid::Uuid;

use crate::store::PgStore;

/// Every key starts with this, so people (and secret scanners) can recognise it.
pub const KEY_PREFIX: &str = "hf_";

/// How many characters of the key `list-keys` shows ("hf_" + 8 hex).
const SHOWN_PREFIX_LEN: usize = 11;

/// A brand-new key: the full secret (show it once) plus what we store.
pub struct NewKey {
    pub secret: String,
    pub prefix: String,
    pub hash: String,
}

/// Makes a new random key.
pub fn generate() -> NewKey {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("the operating system could not give random bytes");
    let secret = format!("{KEY_PREFIX}{}", hex::encode(bytes));
    NewKey {
        prefix: secret[..SHOWN_PREFIX_LEN].to_string(),
        hash: hash(&secret),
        secret,
    }
}

/// The fingerprint we store and compare: hex SHA-256 of the full key.
pub fn hash(key: &str) -> String {
    hex::encode(Sha256::digest(key.as_bytes()))
}

/// Reads `Authorization: Bearer <key>`. Returns None if it is missing or malformed.
fn bearer_key(parts: &Parts) -> Option<&str> {
    let value = parts.headers.get(AUTHORIZATION)?.to_str().ok()?;
    let key = value.strip_prefix("Bearer ")?.trim();
    if key.starts_with(KEY_PREFIX) && key.len() <= 128 { Some(key) } else { None }
}

/// The caller's key id. Put this in a handler's arguments and the handler only
/// runs for requests with a valid, non-revoked key; others get 401.
pub struct ApiKey(pub Uuid);

impl<S> FromRequestParts<S> for ApiKey
where
    PgStore: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = (StatusCode, Json<Value>);

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let unauthorized = || {
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "missing or invalid API key" })),
            )
        };

        let Some(key) = bearer_key(parts) else {
            warn!("request rejected: no API key");
            return Err(unauthorized());
        };

        let store = PgStore::from_ref(state);
        match store.find_api_key(&hash(key)).await {
            Ok(Some(id)) => Ok(ApiKey(id)),
            Ok(None) => {
                warn!("request rejected: unknown or revoked API key");
                Err(unauthorized())
            }
            Err(e) => {
                error!(error = %e, "database error while checking API key");
                Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": "database error" })),
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Request;

    fn parts_with(auth: Option<&str>) -> Parts {
        let mut req = Request::builder();
        if let Some(a) = auth {
            req = req.header(AUTHORIZATION, a);
        }
        req.body(()).unwrap().into_parts().0
    }

    #[test]
    fn new_keys_look_right_and_are_different() {
        let a = generate();
        let b = generate();
        assert!(a.secret.starts_with("hf_"));
        assert_eq!(a.secret.len(), 3 + 64);
        assert_ne!(a.secret, b.secret);
        assert!(a.secret.starts_with(&a.prefix));
    }

    #[test]
    fn stored_hash_matches_the_key_but_is_not_the_key() {
        let k = generate();
        assert_eq!(hash(&k.secret), k.hash);
        assert_ne!(k.hash, k.secret);
        assert!(!k.hash.contains(&k.secret[3..]));
    }

    #[test]
    fn bearer_header_is_read_correctly() {
        assert_eq!(bearer_key(&parts_with(Some("Bearer hf_abc"))), Some("hf_abc"));
        assert_eq!(bearer_key(&parts_with(None)), None);
        assert_eq!(bearer_key(&parts_with(Some("hf_abc"))), None); // no "Bearer "
        assert_eq!(bearer_key(&parts_with(Some("Bearer abc"))), None); // not a HookForge key
        assert_eq!(bearer_key(&parts_with(Some("Basic hf_abc"))), None);
    }
}
