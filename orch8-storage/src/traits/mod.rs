mod sequence;
pub use sequence::*;

mod instance;
pub use instance::*;

mod execution_tree;
pub use execution_tree::*;

mod output;
pub use output::*;

mod signal;
pub use signal::*;

mod worker;
pub use worker::*;

mod scheduling;
pub use scheduling::*;

mod admin;
pub use admin::*;

mod telemetry;
pub use telemetry::*;

mod attention;
pub use attention::*;

mod ai;
pub use ai::*;

mod tenancy;
pub use tenancy::*;

#[allow(clippy::wildcard_imports)]
use super::*;

pub trait StorageBackend:
    CoreStorage
    + AdminStore
    + TelemetryStore
    + AttentionStore
    + AiStore
    + TenancyStore
    + orch8_push::PushOutboxStore
    + Send
    + Sync
    + 'static
{
}

/// Blanket impl: any type implementing all sub-traits automatically
/// implements `StorageBackend`.
impl<T> StorageBackend for T where
    T: CoreStorage
        + AdminStore
        + TelemetryStore
        + AttentionStore
        + AiStore
        + TenancyStore
        + orch8_push::PushOutboxStore
        + Send
        + Sync
        + 'static
{
}
