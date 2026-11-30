//! # CambiumDB
//!
//! A distributed content store with a 3-tier read-through cache and dual
//! HTTP/gRPC transports.
//!
//! ## Architecture
//!
//! ```text
//!   ┌──────────┐    ┌──────────┐
//!   │   HTTP   │    │   gRPC   │    ← transport layer (thin wrappers)
//!   │  (axum)  │    │ (tonic)  │
//!   └────┬─────┘    └────┬─────┘
//!        │               │
//!        └──────┬────────┘
//!               │
//!        ┌──────▼──────┐
//!        │  AuthLayer  │              ← Tower middleware (API key + policy)
//!        └──────┬──────┘
//!               │
//!        ┌──────▼──────┐
//!        │ Store│              ← business logic orchestrator
//!        └──┬───┬───┬──┘
//!           │   │   │
//!     ┌─────┘   │   └─────┐
//!     ▼         ▼         ▼
//!   ┌────┐  ┌────┐  ┌────┐
//!   │ L1 │  │ L2 │  │ L3 │
//!   │moka│  │Redis│ │ S3 │          ← cache tiers
//!   └────┘  └────┘  └────┘
//!   ~1 µs   ~1 ms   ~50 ms
//! ```
//!
//! ## Module map
//!
//! - [`config`] — Environment-based configuration (`envy`).
//! - [`store`] — Core storage orchestrator and all cache tiers (L1/L2/L3),
//!   circuit breaker, write-behind flush worker, pub/sub cache sync, and
//!   metadata index.
//! - [`auth`] — Tower-based API key authentication and per-client policy
//!   authorization.
//! - [`transport`] — HTTP (Axum) and gRPC (Tonic) servers, both thin
//!   wrappers that delegate to `Store`.
//! - [`observability`] — Prometheus metrics registration and helpers.
//!
//! ## Request flow
//!
//! 1. A request arrives via HTTP or gRPC.
//! 2. The `AuthLayer` (Tower middleware) authenticates the API key and checks
//!    path/operation policies.
//! 3. The transport handler converts protocol-specific types into domain types
//!    and calls `Store`.
//! 4. `Store` cascades through L1 → L2 → L3 on reads, and writes
//!    through (or behind) all tiers on writes.

pub mod auth;
pub mod config;
pub mod observability;
pub mod store;
pub mod transport;
