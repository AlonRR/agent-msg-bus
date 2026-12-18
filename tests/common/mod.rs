//! Shared by the integration tests that need a broker which reports a chosen build.
//!
//! The version gate (`hook::SESSION_ADDRESS_MIN_BROKER`) reads the broker's `/health`. Before the
//! 0.5.0 release commit no real build reaches it, so a test that needs the gate open, or shut, serves
//! the real broker behind a `/health` that says what the test wants: every other route is the real
//! one, so what the client does next is exercised for real.

#![allow(dead_code)]

pub mod broker;
pub mod scratch;
pub use scratch::scratch;

use agent_msg_bus::server::{app, AppState};
use axum::routing::get;
use axum::{Json, Router};

/// The broker's own routes, with `/health` answering as a broker of `version` would.
pub fn app_reporting(state: AppState, version: &'static str) -> Router {
    Router::new()
        .route(
            "/health",
            get(move || async move {
                Json(serde_json::json!({"ok": true, "role": "broker", "version": version}))
            }),
        )
        .fallback_service(app(state))
}
