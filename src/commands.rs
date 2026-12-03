//! Admin commands for the server owner, run on the server itself:
//!
//!   hookforge create-key --name "Shop A"
//!   hookforge list-keys
//!   hookforge revoke-key <key-id>
//!
//! There is deliberately no API for creating keys: only someone who can run
//! the program next to the database can add customers.

use uuid::Uuid;

use crate::apikey;
use crate::store::PgStore;

const USAGE: &str = "usage:
  hookforge                          start the server
  hookforge create-key --name NAME   make a new API key (shown once)
  hookforge list-keys                show all keys (never the secret)
  hookforge revoke-key KEY_ID        block a key immediately";

/// Longest name we accept for a key.
const MAX_NAME_LEN: usize = 100;

/// Runs one command. Returns the process exit code (0 = success).
pub async fn run(store: &PgStore, args: &[String]) -> i32 {
    match args.first().map(String::as_str) {
        Some("create-key") => create_key(store, &args[1..]).await,
        Some("list-keys") => list_keys(store).await,
        Some("revoke-key") => revoke_key(store, &args[1..]).await,
        Some("help" | "--help" | "-h") => {
            println!("{USAGE}");
            0
        }
        _ => {
            eprintln!("unknown command\n\n{USAGE}");
            2
        }
    }
}

async fn create_key(store: &PgStore, args: &[String]) -> i32 {
    let name = match args {
        [flag, name] if flag == "--name" => name.trim(),
        _ => {
            eprintln!("usage: hookforge create-key --name NAME");
            return 2;
        }
    };
    if name.is_empty() || name.len() > MAX_NAME_LEN {
        eprintln!("the name must be 1 to {MAX_NAME_LEN} characters");
        return 2;
    }

    let key = apikey::generate();
    match store.create_api_key(name, &key.prefix, &key.hash).await {
        Ok(id) => {
            println!("API key created for \"{name}\" (id {id})");
            println!("{}", key.secret);
            println!("Save it now: it is not stored and will not be shown again.");
            0
        }
        Err(e) => {
            eprintln!("could not save the key: {e}");
            1
        }
    }
}

async fn list_keys(store: &PgStore) -> i32 {
    match store.list_api_keys().await {
        Ok(keys) if keys.is_empty() => {
            println!("no API keys yet. Create one with: hookforge create-key --name NAME");
            0
        }
        Ok(keys) => {
            for k in keys {
                let status = match k.revoked_at {
                    Some(t) => format!("revoked {}", t.format("%Y-%m-%d")),
                    None => "active".to_string(),
                };
                println!(
                    "{}  {}...  {:<8}  created {}  {}",
                    k.id,
                    k.key_prefix,
                    status,
                    k.created_at.format("%Y-%m-%d"),
                    k.name
                );
            }
            0
        }
        Err(e) => {
            eprintln!("could not list keys: {e}");
            1
        }
    }
}

async fn revoke_key(store: &PgStore, args: &[String]) -> i32 {
    let Some(Ok(id)) = args.first().map(|s| s.parse::<Uuid>()) else {
        eprintln!("usage: hookforge revoke-key KEY_ID   (the id from list-keys)");
        return 2;
    };
    match store.revoke_api_key(id).await {
        Ok(true) => {
            println!("key {id} revoked: requests using it now get 401");
            0
        }
        Ok(false) => {
            eprintln!("no active key with id {id}");
            1
        }
        Err(e) => {
            eprintln!("could not revoke the key: {e}");
            1
        }
    }
}
