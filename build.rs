// Rebuild when a migration file changes, so sqlx::migrate!() embeds the new SQL.
fn main() {
    println!("cargo:rerun-if-changed=migrations");
}