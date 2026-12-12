//! Postgres persistence for circuit breakers. Only `Open` rows are written by
//! the registry; rehydration on boot reads them back so a crash mid-cooldown
//! does not reset every tripped breaker to `Closed`.

use chrono::DateTime;
use chrono::Utc;

pub(super) type BreakerRow = (String, String, String, i32, i32, i64, Option<DateTime<Utc>>);
