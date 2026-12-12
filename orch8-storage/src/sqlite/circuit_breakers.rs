//! SQLite persistence for circuit breakers.
//!
//! Only `Open` rows are ever written by the registry — this module exposes
//! simple upsert/list/delete primitives; the state-machine logic lives in
//! `orch8_engine::circuit_breaker`.
