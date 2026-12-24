use serde::{Deserialize, Serialize};

use super::SecretString;

/// Cadence (seconds) at which each engine node refreshes its cluster
/// heartbeat. `engine.node_reaper_stale_secs` must exceed it, otherwise
/// live nodes are reaped between two heartbeats.
pub const NODE_HEARTBEAT_INTERVAL_SECS: u64 = 10;

/// Process assembly role. Each role starts only its declared listeners and
/// background services; unknown values fail during deserialization.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    #[default]
    AllInOne,
    Control,
    Executor,
    Gateway,
    Edge,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    #[serde(default)]
    pub role: NodeRole,
    /// Optional outbound managed-cloud gRPC endpoint. Control-only: local
    /// nodes never request workload payloads on this session.
    #[serde(default)]
    pub managed_control_endpoint: String,
    #[serde(default)]
    pub managed_control_api_key: SecretString,
    #[serde(default)]
    pub managed_control_tenant_id: String,
    #[serde(default)]
    pub managed_control_worker_id: String,
    #[serde(default)]
    pub managed_control_runtime_id: String,
    /// Routing headers sent on every managed-control and worker request (gRPC
    /// metadata and REST headers), e.g. `fly-force-instance-id` when several
    /// engines share one load-balanced host. Not secrets; never credentials.
    /// Usually set from a join token's `headers`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub managed_control_headers: std::collections::BTreeMap<String, String>,
    /// Operator placement labels for this node (e.g. from an executor join
    /// token). Advertised coarsely; never contain workload data.
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
    /// Coarse region label for this node (e.g. `eu-west-1`). Empty = unset.
    #[serde(default)]
    pub region: String,
    /// Exact sequence revisions to prewarm on this native executor.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wasm_prewarm_revisions: Vec<crate::ids::SequenceId>,
}
