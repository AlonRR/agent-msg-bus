/// The build this binary is. Read from `Cargo.toml` at compile time, so a client cannot report a
/// version it is not — which is the entire point of putting it on the wire.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub mod autoupdate;
pub mod client;
pub mod hook;
pub mod identity;
pub mod job;
pub mod outbox;
pub mod provenance;
pub mod hub;
pub mod relay;
pub mod restart;
pub mod server;
pub mod sign;
pub mod store;
pub mod tls;
pub mod update;
pub mod watch;

/// Self-removing temp paths for the unit tests; the same file the integration tests include.
#[cfg(test)]
#[path = "../tests/common/scratch.rs"]
mod scratch;
