pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS engine_release_activation (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    min_writer_protocol INTEGER NOT NULL CHECK(min_writer_protocol=1),
    active INTEGER NOT NULL DEFAULT 0 CHECK(active IN (0,1)), activated_at TEXT
);

CREATE TABLE IF NOT EXISTS circuit_breaker_order (
 tenant_id TEXT NOT NULL, handler TEXT NOT NULL, allocated_generation INTEGER NOT NULL DEFAULT 0,
 applied_generation INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(tenant_id,handler),
 CHECK(allocated_generation >= applied_generation AND applied_generation >= 0)
);
CREATE TABLE IF NOT EXISTS worker_report_intents (
    id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, task_id TEXT NOT NULL,
    instance_id TEXT NOT NULL, claim_epoch INTEGER NOT NULL CHECK(claim_epoch >= 0),
    kind TEXT NOT NULL CHECK(kind IN ('completed','failed')),
    continuity_id TEXT REFERENCES continuity_executions(continuity_id), record TEXT NOT NULL,
    report_applied INTEGER NOT NULL DEFAULT 0, breaker_applied INTEGER NOT NULL,
    acked INTEGER NOT NULL DEFAULT 0, lease_token TEXT, lease_until TEXT,
    breaker_generation INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, UNIQUE(task_id,claim_epoch,kind)
);
CREATE INDEX IF NOT EXISTS idx_worker_report_pending ON worker_report_intents(created_at,id) WHERE acked=0;
CREATE INDEX IF NOT EXISTS idx_worker_report_accounting_order ON worker_report_intents(tenant_id,json_extract(record,'$.scope.handler'),breaker_generation) WHERE breaker_applied=0;

CREATE TABLE IF NOT EXISTS instance_awaits (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    instance_id TEXT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    run_id TEXT NOT NULL, block_id TEXT NOT NULL, activation_id TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK(generation > 0),
    status TEXT NOT NULL CHECK(status IN ('pending','resolved','timed_out','cancelled')),
    deadline_at TEXT, record TEXT NOT NULL,
    UNIQUE(tenant_id,instance_id,block_id,generation)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_instance_awaits_active ON instance_awaits(tenant_id,instance_id,block_id) WHERE status='pending';
CREATE INDEX IF NOT EXISTS idx_instance_awaits_due ON instance_awaits(deadline_at,instance_id) WHERE status='pending' AND deadline_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS retired_instance_ids (instance_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS instance_tx_active (
    instance_id TEXT PRIMARY KEY REFERENCES task_instances(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS instance_tx_heads (
    instance_id TEXT PRIMARY KEY REFERENCES task_instances(id) ON DELETE CASCADE,
    version INTEGER NOT NULL CHECK(version >= 0),
    sequence INTEGER NOT NULL CHECK(sequence >= 0)
);
CREATE TABLE IF NOT EXISTS instance_events (
    tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence > 0),
    operation_id TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(tenant_id, instance_id, sequence)
);
CREATE TABLE IF NOT EXISTS instance_tx_receipts (
    tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, operation_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL, result TEXT NOT NULL,
    PRIMARY KEY(tenant_id, instance_id, operation_id)
);
CREATE TABLE IF NOT EXISTS instance_deadlines (
    instance_id TEXT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    activation_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('sla','human_input')),
    due_at TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY(instance_id,activation_id,kind)
);
CREATE INDEX IF NOT EXISTS idx_instance_deadlines_due ON instance_deadlines(due_at,instance_id);
CREATE TABLE IF NOT EXISTS terminal_snapshots (
    tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, transition_version INTEGER NOT NULL,
    record TEXT NOT NULL, PRIMARY KEY(tenant_id,instance_id,transition_version)
);
CREATE TABLE IF NOT EXISTS terminal_intents (
    tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, transition_version INTEGER NOT NULL,
    policy TEXT NOT NULL CHECK(policy IN ('parent_wake','compensation','cleanup','webhook')),
    status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','claimed','done','ambiguous')),
    claim_token TEXT, lease_until TEXT,
    PRIMARY KEY(tenant_id,instance_id,transition_version,policy),
    FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots(tenant_id,instance_id,transition_version)
);
CREATE INDEX IF NOT EXISTS idx_terminal_intents_pending ON terminal_intents(status,lease_until);
CREATE TABLE IF NOT EXISTS terminal_dispatches (
    tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, transition_version INTEGER NOT NULL,
    policy TEXT NOT NULL, step_key TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('started','done','ambiguous')),
    PRIMARY KEY(tenant_id,instance_id,transition_version,policy,step_key)
);
-- Generation-scoped evidence avoids unbounded JSON aggregation and hex expansion.
CREATE TABLE IF NOT EXISTS terminal_snapshot_outputs (
 tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, transition_version INTEGER NOT NULL,
 output_id TEXT NOT NULL, block_id TEXT NOT NULL, output_ref TEXT, created_at TEXT NOT NULL,
 record TEXT NOT NULL, PRIMARY KEY(tenant_id,instance_id,transition_version,output_id),
 FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS terminal_snapshot_output_view ON terminal_snapshot_outputs(tenant_id,instance_id,transition_version,block_id,created_at DESC,output_id DESC);
CREATE TABLE IF NOT EXISTS terminal_snapshot_tree (
 tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, transition_version INTEGER NOT NULL,
 node_id TEXT NOT NULL, record TEXT NOT NULL,
 PRIMARY KEY(tenant_id,instance_id,transition_version,node_id),
 FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS terminal_snapshot_kv (
 tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, transition_version INTEGER NOT NULL,
 key TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY(tenant_id,instance_id,transition_version,key),
 FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS terminal_snapshot_payloads (
 tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, transition_version INTEGER NOT NULL,
 ref_key TEXT NOT NULL, payload TEXT, payload_bytes BLOB, compression TEXT,
 PRIMARY KEY(tenant_id,instance_id,transition_version,ref_key),
 FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS sequences (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    deprecated INTEGER NOT NULL DEFAULT 0 CHECK(deprecated IN (0, 1)),
    status TEXT NOT NULL DEFAULT 'production',
    blocks TEXT NOT NULL,
    interceptors TEXT,
    input_schema TEXT,
    sla TEXT,
    on_failure TEXT,
    on_cancel TEXT,
    placement TEXT,
    created_at TEXT NOT NULL,
    sub_tenant TEXT,
    embed TEXT
);

CREATE TABLE IF NOT EXISTS task_instances (
    id TEXT PRIMARY KEY,
    sequence_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'scheduled',
    next_fire_at TEXT,
    deadline_at TEXT,
    priority INTEGER NOT NULL DEFAULT 1,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    metadata TEXT NOT NULL DEFAULT '{}',
    context TEXT NOT NULL DEFAULT '{}',
    concurrency_key TEXT,
    max_concurrency INTEGER,
    idempotency_key TEXT,
    session_id TEXT,
    parent_instance_id TEXT,
    budget TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    sub_tenant TEXT,
    -- Claim token of the scheduler lease (Postgres migration 100): set by
    -- claim_due, cleared by the stale-instance reaper; the lease heartbeat
    -- only renews while it still matches.
    claimed_at TEXT,
    mutation_version INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS execution_tree (
    id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    block_id TEXT NOT NULL,
    parent_id TEXT,
    block_type TEXT NOT NULL,
    branch_index INTEGER,
    state TEXT NOT NULL DEFAULT 'pending',
    started_at TEXT,
    completed_at TEXT,
    activation_id TEXT,
    FOREIGN KEY (instance_id) REFERENCES task_instances(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS block_outputs (
    id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    block_id TEXT NOT NULL,
    output TEXT NOT NULL DEFAULT '{}',
    output_ref TEXT,
    output_size INTEGER NOT NULL DEFAULT 0,
    attempt INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY (instance_id) REFERENCES task_instances(id) ON DELETE CASCADE
);
-- Current substantive output projection (Postgres migration 125).
CREATE INDEX IF NOT EXISTS idx_task_instances_waiting_deadline
    ON task_instances(deadline_at,id) WHERE state='waiting' AND deadline_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_block_outputs_current
    ON block_outputs(instance_id, block_id, created_at DESC, id DESC)
    WHERE (output_ref IS NULL OR output_ref NOT IN ('__retry__', '__in_progress__'))
      AND substr(block_id, 1, 13) <> '_interceptor:'
      AND substr(block_id, 1, 5) <> '_sla:';
-- Current diagnostic snapshots (Postgres migration 126).
CREATE INDEX IF NOT EXISTS idx_block_outputs_diagnostics
    ON block_outputs(instance_id, block_id, created_at DESC, id DESC)
    WHERE (output_ref IS NULL OR output_ref <> '__in_progress__')
      AND substr(block_id, 1, 13) <> '_interceptor:'
      AND substr(block_id, 1, 5) <> '_sla:';

CREATE TABLE IF NOT EXISTS rate_limits (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    max_count INTEGER NOT NULL,
    window_seconds INTEGER NOT NULL,
    current_count INTEGER NOT NULL DEFAULT 0,
    window_start TEXT NOT NULL,
    UNIQUE(tenant_id, resource_key)
);

CREATE TABLE IF NOT EXISTS signal_inbox (
    id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    signal_type TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    delivered INTEGER NOT NULL DEFAULT 0 CHECK(delivered IN (0, 1)),
    created_at TEXT NOT NULL,
    delivered_at TEXT,
    FOREIGN KEY (instance_id) REFERENCES task_instances(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS cron_schedules (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    sequence_id TEXT NOT NULL,
    cron_expr TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    metadata TEXT NOT NULL DEFAULT '{}',
    overlap_policy TEXT NOT NULL DEFAULT 'allow',
    skipped_fires INTEGER NOT NULL DEFAULT 0,
    last_skipped_at TEXT,
    next_fire_at TEXT,
    last_triggered_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    -- Claim lease: set by claim_due_cron_schedules, cleared when the fire
    -- times advance; an expired lease makes the schedule claimable again.
    claimed_until TEXT
);

CREATE TABLE IF NOT EXISTS worker_task_invocations (
    task_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    record TEXT NOT NULL CHECK(json_valid(record))
);
CREATE INDEX IF NOT EXISTS worker_invocation_native_node ON execution_tree(instance_id,block_id) WHERE state IN ('pending','running','waiting');
CREATE INDEX IF NOT EXISTS worker_task_invocations_instance ON worker_task_invocations(tenant_id,instance_id);

CREATE TABLE IF NOT EXISTS worker_tasks (
    id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    block_id TEXT NOT NULL,
    handler_name TEXT NOT NULL,
    params TEXT NOT NULL DEFAULT '{}',
    context TEXT NOT NULL DEFAULT '{}',
    state TEXT NOT NULL DEFAULT 'pending',
    worker_id TEXT,
    queue_name TEXT,
    requirements TEXT NOT NULL DEFAULT '{}',
    output TEXT,
    error_message TEXT,
    error_retryable INTEGER,
    attempt INTEGER NOT NULL DEFAULT 0,
    timeout_ms INTEGER,
    heartbeat_timeout_secs INTEGER CHECK(heartbeat_timeout_secs BETWEEN 1 AND 4294967295),
    wait_for_callback INTEGER NOT NULL DEFAULT FALSE,
    claimed_at TEXT,
    heartbeat_at TEXT,
    claim_epoch INTEGER NOT NULL DEFAULT 0 CHECK(claim_epoch >= 0),
    resume_checkpoint TEXT,
    checkpoint_seq INTEGER NOT NULL DEFAULT 0 CHECK(checkpoint_seq >= 0),
    completed_at TEXT,
    created_at TEXT NOT NULL,
    -- Distributed execution (Postgres migration 095).
    effect_id TEXT,
    continuity_epoch INTEGER CHECK(continuity_epoch >= 0),
    lease_secs INTEGER CHECK(lease_secs > 0),
    carries_credentials INTEGER NOT NULL DEFAULT 0,
    claimed_runtime_kind TEXT,
    -- Retry row not yet bound by its re-dispatch (Postgres migration 096).
    awaiting_dispatch INTEGER NOT NULL DEFAULT 0,
    -- Owning tenant, denormalised from task_instances at insert (Postgres
    -- migration 103). Informational on SQLite: tenant polls still join the
    -- instance, so rows written before this column existed stay claimable.
    tenant_id TEXT,
    UNIQUE(instance_id, block_id),
    FOREIGN KEY (instance_id) REFERENCES task_instances(id) ON DELETE CASCADE
);

-- Mobile delegation discovery rotates over pending placement candidates.
CREATE INDEX IF NOT EXISTS idx_mobile_delegation_discovery
    ON worker_tasks(created_at, id)
    WHERE state = 'pending' AND awaiting_dispatch = 0 AND requirements <> '{}';

CREATE TABLE IF NOT EXISTS worker_task_attempt_events (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    claim_epoch INTEGER NOT NULL CHECK(claim_epoch >= 0),
    worker_id TEXT,
    event TEXT NOT NULL CHECK(event IN (
        'claimed', 'reclaimed', 'completed', 'failed',
        'timed_out', 'cancelled', 'stale_mutation_rejected'
    )),
    reason TEXT,
    -- No foreign key: task rows may be deleted during retries while this
    -- append-only evidence must survive.
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_worker_task_attempt_events_task
    ON worker_task_attempt_events(task_id, created_at, id);

CREATE TABLE IF NOT EXISTS worker_registrations (
    worker_id TEXT NOT NULL,
    handler_name TEXT NOT NULL,
    queue_name TEXT,
    version TEXT,
    tenant_id TEXT,
    last_seen_at TEXT NOT NULL,
    PRIMARY KEY (worker_id, handler_name)
);

CREATE TABLE IF NOT EXISTS resource_pools (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL,
    strategy TEXT NOT NULL DEFAULT 'round_robin',
    round_robin_index INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, name)
);

CREATE TABLE IF NOT EXISTS pool_resources (
    id TEXT PRIMARY KEY,
    pool_id TEXT NOT NULL,
    resource_key TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    weight INTEGER NOT NULL DEFAULT 1,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    daily_cap INTEGER NOT NULL DEFAULT 0,
    daily_usage INTEGER NOT NULL DEFAULT 0,
    daily_usage_date TEXT,
    warmup_start TEXT,
    warmup_days INTEGER NOT NULL DEFAULT 0,
    warmup_start_cap INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY (pool_id) REFERENCES resource_pools(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS checkpoints (
    id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    checkpoint_data TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    FOREIGN KEY (instance_id) REFERENCES task_instances(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS externalized_state (
    ref_key TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    payload TEXT,                    -- raw JSON when compression IS NULL
    payload_bytes BLOB,              -- zstd-compressed JSON when compression = 'zstd'
    compression TEXT,                -- NULL or 'zstd'
    size_bytes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    expires_at TEXT,
    -- Cascade deletes so instance teardown atomically drops its payloads.
    -- Only enforced when the connection has `PRAGMA foreign_keys = ON`
    -- (set in SqliteConnectOptions; without it SQLite silently ignores the
    -- constraint and we'd leak rows after instance deletion).
    FOREIGN KEY (instance_id) REFERENCES task_instances(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_externalized_state_instance
    ON externalized_state(instance_id);

CREATE TABLE IF NOT EXISTS audit_log (
    id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT,
    block_id TEXT,
    details TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    session_key TEXT NOT NULL,
    data TEXT NOT NULL DEFAULT '{}',
    state TEXT NOT NULL DEFAULT 'active',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    expires_at TEXT,
    UNIQUE(tenant_id, session_key)
);
CREATE INDEX IF NOT EXISTS idx_sessions_tenant_id ON sessions(tenant_id, id DESC);

CREATE TABLE IF NOT EXISTS cluster_nodes (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    registered_at TEXT NOT NULL,
    last_heartbeat_at TEXT NOT NULL,
    drain INTEGER NOT NULL DEFAULT 0 CHECK(drain IN (0, 1)),
    drain_started_at TEXT,
    stopped_at TEXT,
    capabilities_withdrawn INTEGER NOT NULL DEFAULT 0 CHECK(capabilities_withdrawn IN (0, 1)),
    execution_handoff_evidence TEXT
);

CREATE TABLE IF NOT EXISTS wasm_revision_readiness (
    node_id TEXT NOT NULL REFERENCES cluster_nodes(id) ON DELETE CASCADE,
    sequence_id TEXT NOT NULL REFERENCES sequences(id) ON DELETE CASCADE,
    ready_until TEXT NOT NULL,
    PRIMARY KEY (sequence_id, node_id)
);

CREATE TABLE IF NOT EXISTS wasm_artifact_retirements (
    tenant_id TEXT NOT NULL,
    digest TEXT NOT NULL CHECK (length(digest) = 64),
    unreferenced_at TEXT NOT NULL,
    retired INTEGER NOT NULL DEFAULT 0 CHECK (retired IN (0,1)),
    PRIMARY KEY (tenant_id, digest)
);

CREATE TABLE IF NOT EXISTS injected_blocks (
    instance_id TEXT PRIMARY KEY,
    blocks TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS plugins (
    name TEXT NOT NULL,
    plugin_type TEXT NOT NULL DEFAULT 'wasm',
    source TEXT NOT NULL,
    tenant_id TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    config TEXT NOT NULL DEFAULT '{}',
    description TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, name)
);

CREATE INDEX IF NOT EXISTS idx_plugins_name ON plugins (name, tenant_id);

CREATE TABLE IF NOT EXISTS triggers (
    slug TEXT PRIMARY KEY,
    sequence_name TEXT NOT NULL,
    version INTEGER,
    tenant_id TEXT NOT NULL,
    namespace TEXT NOT NULL DEFAULT 'default',
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    secret TEXT,
    trigger_type TEXT NOT NULL DEFAULT 'webhook',
    config TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- Cluster/restart-safe replay claims for signed inbound webhooks.
CREATE TABLE IF NOT EXISTS webhook_replay_nonces (
    trigger_slug TEXT NOT NULL,
    nonce TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (trigger_slug, nonce),
    FOREIGN KEY (trigger_slug) REFERENCES triggers(slug) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_webhook_replay_nonces_expiry
    ON webhook_replay_nonces(expires_at);

-- Runtime state for polling triggers (trigger_type = 'activepieces_poll'):
-- opaque dedupe cursor returned by the sidecar plus failure bookkeeping.
-- Rows are deleted explicitly alongside their trigger (see triggers::delete).
CREATE INDEX IF NOT EXISTS idx_triggers_tenant_slug ON triggers (tenant_id, slug COLLATE BINARY);

CREATE TABLE IF NOT EXISTS trigger_poll_state (
    slug TEXT PRIMARY KEY,
    state TEXT NOT NULL DEFAULT 'null',
    last_poll_at TEXT,
    last_error TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    -- Per-trigger poll lease (one polling node at a time).
    lease_owner TEXT,
    lease_until TEXT
);

CREATE TABLE IF NOT EXISTS credentials (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'api_key',
    value TEXT NOT NULL,
    expires_at TEXT,
    refresh_url TEXT,
    refresh_token TEXT,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    description TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    -- OAuth2 refresh lease (one refreshing node at a time); after a failed
    -- refresh it holds the credential off until its back-off elapses.
    refresh_claimed_until TEXT,
    -- Consecutive failed refreshes (back-off exponent, reset on success).
    refresh_failures INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_credentials_tenant ON credentials(tenant_id);
CREATE INDEX IF NOT EXISTS idx_credentials_expires ON credentials(expires_at);

CREATE INDEX IF NOT EXISTS idx_task_instances_state_fire ON task_instances(state, next_fire_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_instances_tenant_idemp ON task_instances(tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_task_instances_concurrency ON task_instances(concurrency_key, state);
CREATE INDEX IF NOT EXISTS idx_task_instances_parent ON task_instances(parent_instance_id);
CREATE INDEX IF NOT EXISTS idx_child_activation
    ON task_instances(parent_instance_id, json_extract(metadata, '$._parent_activation'), created_at, id)
    WHERE parent_instance_id IS NOT NULL AND json_type(metadata, '$._parent_activation') = 'text';
CREATE INDEX IF NOT EXISTS idx_child_legacy_block
    ON task_instances(parent_instance_id, json_extract(metadata, '$._parent_block_id'), created_at, id)
    WHERE parent_instance_id IS NOT NULL AND json_type(metadata, '$._parent_activation') IS NULL
      AND json_type(metadata, '$._parent_block_id') = 'text';
CREATE INDEX IF NOT EXISTS idx_child_adoption
    ON task_instances(parent_instance_id, json_extract(metadata, '$._parent_block_id'), (CASE WHEN instr(json_extract(metadata, '$._parent_activation'), '/') = 0 THEN '' ELSE substr(json_extract(metadata, '$._parent_activation'), instr(json_extract(metadata, '$._parent_activation'), '/') + 1) END), created_at DESC, id DESC)
    WHERE parent_instance_id IS NOT NULL AND json_type(metadata, '$._parent_block_id') = 'text'
      AND json_type(metadata, '$._parent_activation') = 'text'
      AND json_type(metadata, '$._superseded') IS NULL AND state <> 'cancelled';
CREATE INDEX IF NOT EXISTS idx_task_instances_session ON task_instances(session_id);
CREATE INDEX IF NOT EXISTS idx_task_instances_session_page ON task_instances(tenant_id, session_id, id DESC) WHERE session_id IS NOT NULL;
-- Scheduler claim (Postgres migration 101): `state = 'scheduled' ORDER BY
-- priority DESC, next_fire_at ASC` served straight from the index instead of
-- a temp B-tree sort of every scheduled row under BEGIN IMMEDIATE (L4-01).
CREATE INDEX IF NOT EXISTS idx_task_instances_claim
    ON task_instances(state, priority DESC, next_fire_at);
-- GC candidate scan (Postgres migration 102, L1-05).
CREATE INDEX IF NOT EXISTS idx_task_instances_terminal_updated
    ON task_instances(updated_at) WHERE state IN ('completed', 'failed', 'cancelled');
-- Index parity with Postgres (L4-13): sequence delete/count, tenant-scoped
-- lists and admission counts, per-instance usage and checkpoint lookups.
CREATE INDEX IF NOT EXISTS idx_task_instances_sequence ON task_instances(sequence_id, state);
CREATE INDEX IF NOT EXISTS idx_task_instances_tenant_state ON task_instances(tenant_id, state);
CREATE INDEX IF NOT EXISTS idx_task_instances_tenant_updated
    ON task_instances(tenant_id, updated_at DESC, id DESC);
-- Tenantless / DLQ lists (Postgres migration 104, L4-07).
CREATE INDEX IF NOT EXISTS idx_task_instances_state_updated
    ON task_instances(state, updated_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_checkpoints_instance ON checkpoints(instance_id, created_at DESC);
-- Cron Skip/Defer overlap probe (L4-08; Postgres uses the metadata GIN).
CREATE INDEX IF NOT EXISTS idx_task_instances_cron_active
    ON task_instances(json_extract(metadata, '$.cron_schedule_id'))
    WHERE state IN ('scheduled', 'running', 'waiting', 'paused');
CREATE INDEX IF NOT EXISTS idx_signal_inbox_instance ON signal_inbox(instance_id, delivered);
CREATE INDEX IF NOT EXISTS idx_signal_inbox_history ON signal_inbox(instance_id, id);
CREATE INDEX IF NOT EXISTS idx_worker_tasks_handler ON worker_tasks(handler_name, state);
CREATE INDEX IF NOT EXISTS idx_worker_tasks_instance_state ON worker_tasks(instance_id, state);
-- Timeout reaper / stranded-dispatch sweep / task list (Postgres migration 103).
CREATE INDEX IF NOT EXISTS idx_worker_tasks_inflight_created
    ON worker_tasks(created_at) WHERE state IN ('pending', 'claimed') AND timeout_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_worker_tasks_stranded
    ON worker_tasks(created_at) WHERE state = 'pending' AND awaiting_dispatch = 1;
CREATE INDEX IF NOT EXISTS idx_worker_tasks_created ON worker_tasks(created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_block_outputs_instance ON block_outputs(instance_id);
CREATE INDEX IF NOT EXISTS idx_block_outputs_history_page
    ON block_outputs(instance_id, created_at, id);
CREATE INDEX IF NOT EXISTS idx_block_outputs_retention
    ON block_outputs(instance_id, block_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_execution_tree_instance ON execution_tree(instance_id);
CREATE INDEX IF NOT EXISTS idx_execution_tree_instance_id ON execution_tree(instance_id, id);
CREATE INDEX IF NOT EXISTS idx_audit_log_instance ON audit_log(instance_id);
CREATE INDEX IF NOT EXISTS idx_audit_log_instance_page
    ON audit_log(instance_id, tenant_id, created_at, id);
CREATE INDEX IF NOT EXISTS idx_audit_log_tenant ON audit_log(tenant_id);
CREATE INDEX IF NOT EXISTS idx_task_instances_waiting_updated
    ON task_instances(updated_at) WHERE state = 'waiting';
-- Backs the stale-instance reaper's running-side scan (Postgres migration
-- 070). The waiting-side index above now serves only the waiting-deadline
-- sweep; the reaper no longer scans `waiting` (parked waiters never
-- heartbeat — their liveness contract is the deadline/timeout sweep).
CREATE INDEX IF NOT EXISTS idx_task_instances_running_updated
    ON task_instances(updated_at) WHERE state = 'running';

-- R7: scope_kind + scope_value columns replace the old parent_instance_id
-- so the handler can pick per-parent or per-tenant dedupe at call time.
-- Both scopes live in one table → one GC sweeper covers both. scope_kind
-- is part of the PK so a 'parent' and a 'tenant' row with the same
-- scope_value and dedupe_key are distinct namespaces.
-- Only `Open` circuit breaker rows are persisted — a correctness backstop
-- so a crash mid-cooldown doesn't reset every tripped breaker. Per-tenant
-- isolation via the composite PK.
CREATE TABLE IF NOT EXISTS circuit_breakers (
    tenant_id TEXT NOT NULL,
    handler TEXT NOT NULL,
    state TEXT NOT NULL,
    failure_count INTEGER NOT NULL,
    failure_threshold INTEGER NOT NULL,
    cooldown_secs INTEGER NOT NULL,
    opened_at TEXT,
    PRIMARY KEY (tenant_id, handler)
);

CREATE TABLE IF NOT EXISTS emit_event_dedupe (
    scope_kind TEXT NOT NULL,
    scope_value TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    child_instance_id TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (scope_kind, scope_value, dedupe_key)
);
CREATE INDEX IF NOT EXISTS idx_emit_event_dedupe_created_at
    ON emit_event_dedupe(created_at);
-- FK child column (Postgres migration 102): instance deletes stay indexed.
CREATE INDEX IF NOT EXISTS idx_emit_event_dedupe_child ON emit_event_dedupe(child_instance_id);

-- Ref#15: lightweight schema version registry. Full per-migration history
-- isn't implemented yet; this table at least records which version of the
-- bundled `SCHEMA` string was applied so downgrades / skew can be detected
-- and surfaced in logs at boot time.
CREATE TABLE IF NOT EXISTS schema_versions (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS instance_kv_state (
    instance_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    expires_at TEXT,
    PRIMARY KEY (instance_id, key)
);

CREATE TABLE IF NOT EXISTS shared_agent_knowledge (
    tenant_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (tenant_id, namespace, key)
);
CREATE INDEX IF NOT EXISTS idx_shared_agent_knowledge_updated
    ON shared_agent_knowledge(tenant_id, namespace, updated_at DESC);

-- Mobile-specific tables (orch8-mobile) ──────────────────────────────────────

CREATE TABLE IF NOT EXISTS telemetry_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    -- Server receive time (Postgres migration 118); `created_at` is the
    -- client-supplied event time and must not drive rollback windows.
    received_at TEXT,
    -- Scope comes from the ingest call. Legacy rows cannot prove their tenant.
    dashboard_tenant_id TEXT,
    dashboard_received_at_us INTEGER,
    dashboard_os_name TEXT,
    dashboard_is_error INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_telemetry_created_at ON telemetry_events(created_at);
CREATE INDEX IF NOT EXISTS idx_telemetry_dashboard_scope
    ON telemetry_events(dashboard_tenant_id, dashboard_received_at_us);

CREATE TABLE IF NOT EXISTS usage_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    instance_id TEXT,
    block_id TEXT,
    kind TEXT NOT NULL,
    model TEXT NOT NULL DEFAULT '',
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_usage_tenant_created ON usage_events(tenant_id, created_at);
-- Per-instance purge and token-budget aggregate (Postgres migration 102).
CREATE INDEX IF NOT EXISTS idx_usage_events_instance ON usage_events(instance_id, kind);

-- Explicit mobile owners. Legacy mobile rows remain separate and are never
-- adopted by whichever account happens to open first.
CREATE TABLE IF NOT EXISTS mobile_accounts (
    id TEXT PRIMARY KEY,
    account_key TEXT NOT NULL UNIQUE,
    principal_issuer TEXT NOT NULL,
    principal_subject TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(epoch > 0),
    active INTEGER NOT NULL CHECK(active IN (0, 1))
);
CREATE TABLE IF NOT EXISTS mobile_catalogs (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES mobile_accounts(id),
    catalog_key TEXT NOT NULL,
    source TEXT NOT NULL,
    signing_authority TEXT NOT NULL,
    UNIQUE(account_id, catalog_key),
    UNIQUE(account_id, id)
);
CREATE TABLE IF NOT EXISTS mobile_catalog_metadata (
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY(account_id, catalog_id, key),
    FOREIGN KEY(account_id, catalog_id) REFERENCES mobile_catalogs(account_id, id)
);
-- Immutable trusted endpoints, separate from rotating credentials and cursors.
CREATE TABLE IF NOT EXISTS mobile_catalog_transports (
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    manifest_url TEXT NOT NULL,
    identity_url TEXT NOT NULL,
    PRIMARY KEY(account_id, catalog_id),
    FOREIGN KEY(account_id, catalog_id) REFERENCES mobile_catalogs(account_id, id)
);
-- Record authorized entry identity even when its content download fails.
CREATE TABLE IF NOT EXISTS mobile_catalog_entry_history (
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL CHECK(version > 0),
    body_digest TEXT NOT NULL CHECK(length(body_digest) = 64),
    PRIMARY KEY(account_id, catalog_id, name, version),
    FOREIGN KEY(account_id, catalog_id) REFERENCES mobile_catalogs(account_id, id)
);
CREATE TABLE IF NOT EXISTS mobile_catalog_signing_keys (
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    key_id TEXT NOT NULL,
    public_key TEXT NOT NULL,
    PRIMARY KEY(account_id, catalog_id, key_id),
    FOREIGN KEY(account_id, catalog_id) REFERENCES mobile_catalogs(account_id, id)
);
-- Keep compact published-version identity after cache eviction/removal. Live
-- definitions remain in the engine's sequences table, with local owner IDs.
CREATE TABLE IF NOT EXISTS mobile_catalog_workflows (
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL CHECK(version > 0),
    source_id TEXT NOT NULL,
    body_digest TEXT NOT NULL CHECK(length(body_digest) = 64),
    sequence_id TEXT UNIQUE REFERENCES sequences(id) ON DELETE SET NULL,
    withdrawn_at_version INTEGER CHECK(withdrawn_at_version >= 0),
    last_cached_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY(account_id, catalog_id, name, version),
    UNIQUE(account_id, catalog_id, source_id, version),
    FOREIGN KEY(account_id, catalog_id) REFERENCES mobile_catalogs(account_id, id)
);
CREATE INDEX IF NOT EXISTS idx_mobile_catalog_workflows_cached
    ON mobile_catalog_workflows(account_id, catalog_id, name, version DESC)
    WHERE sequence_id IS NOT NULL;

-- Durable scoped requests are not scheduler instances until a scoped
-- dispatcher has installed its immutable handler/credential ownership.
CREATE TABLE IF NOT EXISTS mobile_catalog_credential_grants (
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    name TEXT NOT NULL CHECK(length(name) > 0 AND length(CAST(name AS BLOB)) <= 128),
    owner_epoch INTEGER NOT NULL CHECK(owner_epoch > 0),
    credential_id TEXT NOT NULL REFERENCES credentials(id) ON DELETE CASCADE,
    PRIMARY KEY(account_id, catalog_id, name),
    FOREIGN KEY(account_id, catalog_id) REFERENCES mobile_catalogs(account_id, id)
);

CREATE TABLE IF NOT EXISTS mobile_catalog_execution_policy (
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL CHECK(version > 0),
    manifest_version INTEGER NOT NULL,
    manifest_digest TEXT NOT NULL CHECK(length(manifest_digest)=64),
    min_sdk_version TEXT NOT NULL CHECK(length(CAST(min_sdk_version AS BLOB)) <= 256),
    required_handlers TEXT NOT NULL,
    PRIMARY KEY(account_id,catalog_id,name,version),
    FOREIGN KEY(account_id,catalog_id) REFERENCES mobile_catalogs(account_id,id)
);

CREATE TABLE IF NOT EXISTS mobile_catalog_run_requests (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    owner_epoch INTEGER NOT NULL CHECK(owner_epoch > 0),
    admitted_manifest_version INTEGER NOT NULL CHECK(admitted_manifest_version >= 0),
    admitted_manifest_digest TEXT NOT NULL CHECK(length(admitted_manifest_digest) = 64),
    sequence_id TEXT REFERENCES sequences(id) ON DELETE SET NULL,
    selected_sequence_id TEXT NOT NULL,
    archive_receipt_id TEXT REFERENCES mobile_catalog_run_archives(request_id),
    workflow_name TEXT NOT NULL,
    workflow_version INTEGER NOT NULL CHECK(workflow_version > 0),
    requested_version INTEGER CHECK(requested_version IS NULL OR requested_version > 0),
    input_bytes INTEGER NOT NULL CHECK(input_bytes >= 0 AND input_bytes <= 1048576),
    input TEXT NOT NULL,
    request_digest TEXT NOT NULL CHECK(length(request_digest) = 64),
    dedup_key TEXT,
    state TEXT NOT NULL CHECK(state IN ('prepared', 'cancelled')),
    created_at TEXT NOT NULL,
    FOREIGN KEY(account_id, catalog_id) REFERENCES mobile_catalogs(account_id, id),
    CHECK(sequence_id IS NULL OR sequence_id = selected_sequence_id),
    CHECK(state <> 'prepared' OR sequence_id IS NOT NULL),
    CHECK(input_bytes = length(CAST(input AS BLOB)))
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_mobile_catalog_run_dedup
    ON mobile_catalog_run_requests(account_id, catalog_id, dedup_key)
    WHERE dedup_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_mobile_catalog_run_owner
    ON mobile_catalog_run_requests(account_id, catalog_id, id);
CREATE INDEX IF NOT EXISTS idx_mobile_catalog_run_pin
    ON mobile_catalog_run_requests(sequence_id) WHERE state = 'prepared';
CREATE INDEX IF NOT EXISTS idx_mobile_catalog_run_epoch ON mobile_catalog_run_requests(account_id,owner_epoch,id);
CREATE INDEX IF NOT EXISTS idx_mobile_catalog_run_usage
    ON mobile_catalog_run_requests(account_id, catalog_id, input_bytes);

CREATE TABLE IF NOT EXISTS mobile_catalog_run_materializations (
    request_id TEXT PRIMARY KEY REFERENCES mobile_catalog_run_requests(id) ON DELETE CASCADE,
    request_fingerprint TEXT NOT NULL CHECK(length(request_fingerprint)=64),
    definition_fingerprint TEXT NOT NULL CHECK(length(definition_fingerprint)=64),
    min_sdk_version TEXT NOT NULL,
    required_handlers TEXT NOT NULL,
    materialized_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mobile_catalog_run_hot_usage
    ON mobile_catalog_run_requests(account_id,catalog_id,input_bytes,archive_receipt_id)
    WHERE archive_receipt_id IS NULL;

CREATE TABLE IF NOT EXISTS mobile_catalog_run_archives (
    request_id TEXT PRIMARY KEY REFERENCES mobile_catalog_run_materializations(request_id),
    account_id TEXT NOT NULL,
    catalog_id TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    receipt_bytes INTEGER NOT NULL CHECK(receipt_bytes > 0 AND receipt_bytes <= 4096),
    receipt_digest TEXT NOT NULL CHECK(length(receipt_digest) = 64),
    FOREIGN KEY(account_id,catalog_id) REFERENCES mobile_catalogs(account_id,id),
    CHECK(receipt_bytes = length(CAST(receipt_json AS BLOB)))
);
CREATE INDEX IF NOT EXISTS idx_mobile_catalog_archive_usage
    ON mobile_catalog_run_archives(account_id,catalog_id,receipt_bytes);

CREATE TABLE IF NOT EXISTS sync_metadata (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS trusted_keys (
    key_id TEXT PRIMARY KEY,
    public_key TEXT NOT NULL,
    trusted_since TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS mobile_dedup (
    dedup_key TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

-- Mobile sync tables ─────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS mobile_devices (
    device_id    TEXT PRIMARY KEY,
    tenant_id    TEXT NOT NULL DEFAULT '',
    push_token   TEXT,
    platform     TEXT NOT NULL DEFAULT 'ios',
    app_version  TEXT,
    active       INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0, 1)),
    last_sync_at TEXT,
    registered_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS mobile_instance_status (
    device_id     TEXT NOT NULL,
    instance_id   TEXT NOT NULL,
    sequence_name TEXT,
    state         TEXT NOT NULL,
    current_step  TEXT,
    handler       TEXT,
    context_summary TEXT,
    steps         TEXT,
    updated_at    TEXT NOT NULL,
    PRIMARY KEY (device_id, instance_id)
);

CREATE TABLE IF NOT EXISTS mobile_approval_requests (
    id            TEXT PRIMARY KEY,
    device_id     TEXT NOT NULL,
    tenant_id     TEXT NOT NULL DEFAULT '',
    instance_id   TEXT NOT NULL,
    block_id      TEXT NOT NULL,
    sequence_name TEXT,
    prompt        TEXT,
    choices       TEXT,
    store_as      TEXT,
    timeout_secs  INTEGER,
    metadata      TEXT,
    state         TEXT NOT NULL DEFAULT 'pending',
    resolution    TEXT,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    resolved_at   TEXT,
    UNIQUE (device_id, instance_id, block_id)
);
CREATE INDEX IF NOT EXISTS idx_mobile_approvals_state ON mobile_approval_requests(state);
CREATE INDEX IF NOT EXISTS idx_mobile_approvals_device ON mobile_approval_requests(device_id);

CREATE TABLE IF NOT EXISTS mobile_commands (
    id           TEXT PRIMARY KEY,
    device_id    TEXT NOT NULL,
    command_type TEXT NOT NULL,
    payload      TEXT NOT NULL DEFAULT '{}',
    created_at   TEXT NOT NULL DEFAULT (datetime('now')),
    acked_at     TEXT
);
CREATE INDEX IF NOT EXISTS idx_mobile_commands_device_pending
    ON mobile_commands(device_id, acked_at);

CREATE TABLE IF NOT EXISTS push_wake_outbox (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    next_attempt_at TEXT,
    lease_until TEXT,
    last_error TEXT,
    terminal_reason TEXT,
    delivered_at TEXT,
    command_acked_at TEXT,
    execution_id TEXT,
    topic TEXT,
    collapse_key TEXT,
    superseded_by TEXT,
    created_at TEXT NOT NULL,
    UNIQUE (tenant_id, device_id, command_id)
);
CREATE INDEX IF NOT EXISTS idx_push_wake_due
    ON push_wake_outbox(next_attempt_at) WHERE status = 'pending';
-- Split due-claim branches (Postgres migration 120).
CREATE INDEX IF NOT EXISTS idx_push_wake_inflight_lease
    ON push_wake_outbox(lease_until) WHERE status = 'in_flight';
CREATE INDEX IF NOT EXISTS idx_push_wake_pending_created
    ON push_wake_outbox(created_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_push_wake_collapse_pending
    ON push_wake_outbox(tenant_id,device_id,collapse_key,created_at)
    WHERE status='pending' AND collapse_key IS NOT NULL;

-- End mobile sync tables ─────────────────────────────────────────────────────

-- Rollback policy tables (server-side, also in SQLite for testing) ────────────

CREATE TABLE IF NOT EXISTS rollback_policies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    sequence_name TEXT NOT NULL,
    error_rate_threshold REAL NOT NULL DEFAULT 0.05,
    time_window_secs INTEGER NOT NULL DEFAULT 300,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
    cooldown_secs INTEGER NOT NULL DEFAULT 3600,
    confirmation_window_secs INTEGER NOT NULL DEFAULT 60,
    webhook_url TEXT,
    min_samples INTEGER NOT NULL DEFAULT 20,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(tenant_id, sequence_name)
);
CREATE INDEX IF NOT EXISTS idx_rollback_policies_tenant ON rollback_policies(tenant_id);
CREATE INDEX IF NOT EXISTS idx_rollback_policies_enabled ON rollback_policies(enabled);

CREATE TABLE IF NOT EXISTS rollback_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL,
    sequence_name TEXT NOT NULL,
    triggered_at TEXT NOT NULL DEFAULT (datetime('now')),
    error_rate REAL NOT NULL,
    threshold REAL NOT NULL,
    previous_manifest_version TEXT,
    reason TEXT NOT NULL DEFAULT 'threshold_breach',
    alert_sent INTEGER NOT NULL DEFAULT 0 CHECK(alert_sent IN (0, 1))
);
CREATE INDEX IF NOT EXISTS idx_rollback_history_tenant ON rollback_history(tenant_id, sequence_name);
CREATE INDEX IF NOT EXISTS idx_rollback_history_triggered ON rollback_history(triggered_at);

-- End mobile-specific tables ─────────────────────────────────────────────────

-- Per-tenant API keys. The secret is never stored — only its SHA-256 hash,
-- which is also the lookup key. Tenant identity is bound to the key here so
-- it can't be spoofed via the X-Tenant-Id header.
CREATE TABLE IF NOT EXISTS api_keys (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    capabilities_json TEXT NOT NULL
        DEFAULT '["operator","worker","device","publisher","approver","auditor"]',
    key_hash TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL,
    last_used_at TEXT,
    expires_at TEXT,
    revoked INTEGER NOT NULL DEFAULT 0 CHECK(revoked IN (0, 1))
);
CREATE INDEX IF NOT EXISTS idx_api_keys_tenant ON api_keys(tenant_id);
CREATE INDEX IF NOT EXISTS idx_api_keys_inventory ON api_keys(tenant_id, id COLLATE BINARY);

CREATE TABLE IF NOT EXISTS webhook_outbox (
    id          TEXT PRIMARY KEY,
    url         TEXT NOT NULL,
    event_type  TEXT NOT NULL,
    instance_id TEXT,
    payload     TEXT NOT NULL,
    attempts    INTEGER NOT NULL DEFAULT 0,
    last_error  TEXT,
    created_at  TEXT NOT NULL,
    delivery_id TEXT,
    -- Delivery queue columns (mirror 071_webhook_outbox_dispatch.sql):
    -- pending rows are claimed by the drain loop / fast path, flipped to
    -- parked when retries exhaust. Pre-existing rows default to 'parked'.
    status          TEXT NOT NULL DEFAULT 'parked',
    next_attempt_at TEXT,
    claimed_at      TEXT
);
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_created ON webhook_outbox(created_at DESC);
-- Drain claim / stale recovery (Postgres migration 104, L4-09).
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_pending_created
    ON webhook_outbox(created_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_inflight
    ON webhook_outbox(claimed_at) WHERE status = 'in_flight';
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_due
    ON webhook_outbox(next_attempt_at) WHERE status = 'pending';

-- Webhook delivery attempt history (delivery inspector). One row per
-- outbound attempt; delivery_id groups one delivery pass. Bounded,
-- redacted metadata only — never payloads or response bodies.
CREATE TABLE IF NOT EXISTS webhook_delivery_attempts (
    id             TEXT PRIMARY KEY,
    delivery_id    TEXT NOT NULL,
    url            TEXT NOT NULL,
    event_type     TEXT NOT NULL,
    instance_id    TEXT,
    attempt_number INTEGER NOT NULL,
    attempted_at   TEXT NOT NULL,
    duration_ms    INTEGER NOT NULL DEFAULT 0,
    success        INTEGER NOT NULL DEFAULT 0 CHECK(success IN (0, 1)),
    status_code    INTEGER,
    error_class    TEXT,
    error_excerpt  TEXT,
    signed         INTEGER NOT NULL DEFAULT 0 CHECK(signed IN (0, 1))
);
CREATE INDEX IF NOT EXISTS idx_webhook_attempts_delivery
    ON webhook_delivery_attempts(delivery_id, attempt_number);
CREATE INDEX IF NOT EXISTS idx_webhook_attempts_time
    ON webhook_delivery_attempts(attempted_at DESC);

CREATE TABLE IF NOT EXISTS queue_routing_rules (
    id             TEXT PRIMARY KEY,
    tenant_id      TEXT NOT NULL,
    handler_name   TEXT NOT NULL,
    match_queue    TEXT,
    queue_override TEXT NOT NULL,
    priority       INTEGER NOT NULL DEFAULT 0,
    enabled        INTEGER NOT NULL DEFAULT 1,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_queue_routing_tenant_handler
    ON queue_routing_rules (tenant_id, handler_name, priority DESC);

CREATE TABLE IF NOT EXISTS worker_commands (
    id         TEXT PRIMARY KEY,
    worker_id  TEXT NOT NULL,
    tenant_id  TEXT NOT NULL DEFAULT '',
    command    TEXT NOT NULL,
    payload    TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_worker_commands_worker ON worker_commands(worker_id, created_at);

CREATE TABLE IF NOT EXISTS worker_version_pins (
    tenant_id    TEXT NOT NULL,
    handler_name TEXT NOT NULL,
    min_version  TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (tenant_id, handler_name)
);

CREATE TABLE IF NOT EXISTS queue_dispatch (
    tenant_id  TEXT NOT NULL,
    queue_name TEXT NOT NULL,
    mode       TEXT NOT NULL DEFAULT 'poll',
    push_url   TEXT,
    secret     TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    revision   TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, queue_name)
);

CREATE TABLE IF NOT EXISTS step_logs (
    id          TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    block_id    TEXT NOT NULL,
    ts          TEXT NOT NULL,
    level       TEXT NOT NULL,
    message     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_step_logs_instance ON step_logs(instance_id, ts);

-- Safe workflow releases (release control plane). State changes use
-- compare-and-swap on `state`; decisions are the immutable audit trail.
CREATE TABLE IF NOT EXISTS workflow_releases (
    id                    TEXT PRIMARY KEY,
    tenant_id             TEXT NOT NULL,
    namespace             TEXT NOT NULL,
    sequence_name         TEXT NOT NULL,
    baseline_sequence_id  TEXT NOT NULL,
    baseline_version      INTEGER NOT NULL,
    candidate_sequence_id TEXT NOT NULL,
    candidate_version     INTEGER NOT NULL,
    state                 TEXT NOT NULL,
    canary_percent        INTEGER NOT NULL DEFAULT 0,
    gates                 TEXT NOT NULL DEFAULT '[]',
    in_flight_policy      TEXT NOT NULL DEFAULT 'pin',
    validation_summary    TEXT,
    canary_started_at     TEXT,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL,
    target                TEXT
);
CREATE INDEX IF NOT EXISTS idx_releases_tenant ON workflow_releases(tenant_id, state);
CREATE INDEX IF NOT EXISTS idx_releases_inventory ON workflow_releases(tenant_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_releases_baseline ON workflow_releases(baseline_sequence_id, state);

CREATE TABLE IF NOT EXISTS release_decisions (
    id         TEXT PRIMARY KEY,
    release_id TEXT NOT NULL,
    from_state TEXT NOT NULL,
    to_state   TEXT NOT NULL,
    actor      TEXT NOT NULL,
    reason     TEXT NOT NULL,
    decided_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_release_decisions_release
    ON release_decisions(release_id, decided_at);

-- Durable event correlation: inbox + wait registrations. Identity is
-- (tenant, event_name, producer_event_id); consumption is one-consumer
-- via the conditional UPDATE from 'pending'.
CREATE TABLE IF NOT EXISTS event_inbox (
    id                TEXT PRIMARY KEY,
    tenant_id         TEXT NOT NULL,
    event_name        TEXT NOT NULL,
    producer_event_id TEXT NOT NULL,
    correlation_key   TEXT NOT NULL,
    payload           TEXT NOT NULL DEFAULT 'null',
    status            TEXT NOT NULL DEFAULT 'pending',
    consumed_by       TEXT,
    received_at       TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_event_inbox_identity
    ON event_inbox(tenant_id, event_name, producer_event_id);
CREATE INDEX IF NOT EXISTS idx_event_inbox_correlation
    ON event_inbox(tenant_id, correlation_key, status);
CREATE INDEX IF NOT EXISTS idx_event_inbox_received
    ON event_inbox(status, received_at);

CREATE TABLE IF NOT EXISTS event_waits (
    id                TEXT PRIMARY KEY,
    tenant_id         TEXT NOT NULL,
    instance_id       TEXT NOT NULL,
    block_id          TEXT NOT NULL,
    event_names       TEXT NOT NULL,
    correlation_key   TEXT NOT NULL,
    join_mode         TEXT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'waiting',
    matched_names     TEXT NOT NULL DEFAULT '[]',
    matched_event_ids TEXT NOT NULL DEFAULT '[]',
    created_at        TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_event_waits_block
    ON event_waits(instance_id, block_id);
CREATE INDEX IF NOT EXISTS idx_event_waits_correlation
    ON event_waits(tenant_id, correlation_key, status);

CREATE TABLE IF NOT EXISTS cron_migration_sources (
    schedule_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    migration_id TEXT NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cron_migration_imports (
    schedule_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    migration_id TEXT NOT NULL,
    ownership_epoch INTEGER NOT NULL CHECK (ownership_epoch > 0),
    last_fire_at TEXT,
    snapshot_sha256 TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cloud_migration_signal_cuts (
    instance_id TEXT PRIMARY KEY REFERENCES task_instances(id) ON DELETE CASCADE,
    migration_id TEXT NOT NULL,
    target_base TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS migration_import_chunks (
    tenant_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    chunk_index INTEGER NOT NULL CHECK (chunk_index >= 0 AND chunk_index < 64),
    payload BLOB NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, digest, chunk_index)
);
CREATE INDEX IF NOT EXISTS migration_import_chunks_expiry ON migration_import_chunks (tenant_id, expires_at);

CREATE TABLE IF NOT EXISTS migration_import_receipts (
    tenant_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    receipt TEXT NOT NULL,
    PRIMARY KEY (tenant_id, digest)
);

CREATE TABLE IF NOT EXISTS readonly_instance_history (
    instance_id TEXT PRIMARY KEY REFERENCES task_instances(id) ON DELETE CASCADE,
    migration_id TEXT NOT NULL
);
-- Independent of native and continuity history: physical IDs are never reusable.
CREATE TABLE IF NOT EXISTS physical_instance_retirements (
    instance_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    capsule_id TEXT NOT NULL,
    retired_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS continuity_executions (
    continuity_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch >= 0),
    owner_runtime_id TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_continuity_executions_tenant
    ON continuity_executions(tenant_id, updated_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_continuity_executions_current_instance
    ON continuity_executions(tenant_id, json_extract(record, '$.current_instance_id'));

CREATE TABLE IF NOT EXISTS continuity_locations (
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL REFERENCES continuity_executions(continuity_id),
    epoch INTEGER NOT NULL CHECK (epoch >= 0),
    runtime_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    handoff_id TEXT,
    record TEXT NOT NULL,
    entered_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, continuity_id, epoch),
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_continuity_locations_instance
    ON continuity_locations(tenant_id, instance_id);
CREATE INDEX IF NOT EXISTS idx_continuity_locations_runtime
    ON continuity_locations(tenant_id, runtime_id, entered_at DESC);

CREATE TABLE IF NOT EXISTS execution_handoffs (
    id TEXT PRIMARY KEY,
    continuity_id TEXT NOT NULL REFERENCES continuity_executions(continuity_id),
    tenant_id TEXT NOT NULL,
    state TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 0),
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_execution_handoffs_continuity
    ON execution_handoffs(tenant_id, continuity_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_execution_handoff_history
    ON execution_handoffs(tenant_id, continuity_id, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS execution_capsules (
    id TEXT PRIMARY KEY,
    continuity_id TEXT NOT NULL REFERENCES continuity_executions(continuity_id),
    tenant_id TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    manifest TEXT NOT NULL,
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);

CREATE TABLE IF NOT EXISTS capsule_imports (
    tenant_id TEXT NOT NULL,
    capsule_id TEXT NOT NULL,
    destination_runtime_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    imported_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, capsule_id, destination_runtime_id),
    UNIQUE (instance_id)
);
CREATE INDEX IF NOT EXISTS idx_capsule_imports_instance
    ON capsule_imports(tenant_id, instance_id);

CREATE TABLE IF NOT EXISTS runtime_capabilities (
    tenant_id TEXT NOT NULL,
    runtime_id TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY (tenant_id, runtime_id)
);
CREATE INDEX IF NOT EXISTS idx_runtime_capabilities_live
    ON runtime_capabilities(tenant_id, expires_at DESC);
-- Expiry sweep (Postgres migration 119).
CREATE INDEX IF NOT EXISTS idx_runtime_capabilities_expiry
    ON runtime_capabilities(expires_at);

CREATE TABLE IF NOT EXISTS effect_receipts (
    id TEXT PRIMARY KEY,
    continuity_id TEXT NOT NULL REFERENCES continuity_executions(continuity_id),
    tenant_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_effect_receipts_continuity
    ON effect_receipts(tenant_id, continuity_id, created_at, id);
CREATE INDEX IF NOT EXISTS idx_effect_receipts_review
    ON effect_receipts (tenant_id, updated_at, id) WHERE state = 'unknown';
CREATE INDEX IF NOT EXISTS idx_effect_receipts_unresolved_instance
    ON effect_receipts(tenant_id, continuity_id, instance_id, state, created_at DESC);
-- Preserve ambiguous effects during instance retention (Postgres migration 124).
CREATE INDEX IF NOT EXISTS idx_effect_receipts_instance_gc
    ON effect_receipts(tenant_id, instance_id, state);
CREATE INDEX IF NOT EXISTS idx_effect_receipts_ambiguous_gc
    ON effect_receipts(tenant_id, continuity_id)
    WHERE state IN ('dispatched', 'unknown');

CREATE TABLE IF NOT EXISTS effect_attempt_bindings (
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch >= 0),
    instance_id TEXT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    block_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt >= 0),
    effect_id TEXT NOT NULL REFERENCES effect_receipts(id) ON DELETE CASCADE,
    PRIMARY KEY (tenant_id, continuity_id, epoch, instance_id, block_id, attempt),
    FOREIGN KEY (tenant_id, continuity_id) REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_effect_attempt_bindings_receipt ON effect_attempt_bindings(effect_id);

CREATE INDEX IF NOT EXISTS idx_effect_attempt_bindings_instance ON effect_attempt_bindings(instance_id);
CREATE TABLE IF NOT EXISTS effect_block_resets (
    tenant_id TEXT NOT NULL,
    instance_id TEXT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    block_id TEXT NOT NULL,
    PRIMARY KEY (instance_id, tenant_id, block_id)
);

CREATE TABLE IF NOT EXISTS provenance_entries (
    id TEXT PRIMARY KEY,
    continuity_id TEXT NOT NULL REFERENCES continuity_executions(continuity_id),
    tenant_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch >= 0),
    entry_sha256 TEXT NOT NULL,
    previous_sha256 TEXT,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE (tenant_id, continuity_id, entry_sha256),
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_provenance_entries_chain
    ON provenance_entries(tenant_id, continuity_id, epoch, created_at, id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_provenance_chain_predecessor
    ON provenance_entries(tenant_id, continuity_id, COALESCE(previous_sha256, ''));
CREATE INDEX IF NOT EXISTS idx_provenance_chain_predecessor_lookup
    ON provenance_entries(tenant_id, continuity_id, previous_sha256);
CREATE INDEX IF NOT EXISTS idx_residency_evaluation_inventory
    ON provenance_entries (tenant_id, continuity_id, created_at DESC, id DESC)
    WHERE json_type(record, '$.residency_evaluation') = 'object';

CREATE TABLE IF NOT EXISTS incident_reproductions (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_incident_reproductions_group
    ON incident_reproductions(tenant_id, fingerprint, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS continuation_grants (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    state TEXT NOT NULL,
    nonce_sha256 TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    consumed_at TEXT,
    record TEXT NOT NULL,
    UNIQUE (tenant_id, nonce_sha256),
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_continuation_grants_active
    ON continuation_grants(tenant_id, continuity_id, expires_at)
    WHERE state = 'active';

CREATE TABLE IF NOT EXISTS placement_decisions (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch >= 0),
    selected_runtime_id TEXT,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_placement_decisions_execution
    ON placement_decisions(tenant_id, continuity_id, epoch, created_at DESC);

CREATE TABLE IF NOT EXISTS continuity_streams (
    stream_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch >= 0),
    next_sequence INTEGER NOT NULL DEFAULT 0 CHECK (next_sequence >= 0),
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    UNIQUE (tenant_id, stream_id),
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_continuity_streams_execution
    ON continuity_streams(tenant_id, continuity_id, epoch);

CREATE TABLE IF NOT EXISTS continuity_stream_frames (
    stream_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence >= 0),
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch >= 0),
    state TEXT NOT NULL,
    checkpoint_sha256 TEXT NOT NULL,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (stream_id, sequence),
    FOREIGN KEY (tenant_id, stream_id)
        REFERENCES continuity_streams(tenant_id, stream_id),
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_continuity_stream_resume
    ON continuity_stream_frames(tenant_id, stream_id, sequence)
    WHERE state IN ('committed', 'retracted');
CREATE INDEX IF NOT EXISTS idx_continuity_stream_expiry
    ON continuity_stream_frames(expires_at);

CREATE TABLE IF NOT EXISTS workflow_invariants (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    sequence_id TEXT NOT NULL,
    sequence_version INTEGER,
    enabled INTEGER NOT NULL CHECK(enabled IN (0, 1)),
    record TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_workflow_invariants_scope
    ON workflow_invariants(tenant_id, sequence_id, sequence_version)
    WHERE enabled = 1;

CREATE TABLE IF NOT EXISTS capsule_effect_imports (
 tenant_id TEXT NOT NULL,
 capsule_id TEXT NOT NULL,
 destination_runtime_id TEXT NOT NULL,
 instance_id TEXT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
 continuity_id TEXT NOT NULL,
 manifest_sha256 TEXT NOT NULL,
 PRIMARY KEY (tenant_id,capsule_id,destination_runtime_id),
 FOREIGN KEY (tenant_id,continuity_id) REFERENCES continuity_executions(tenant_id,continuity_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_capsule_effect_imports_instance ON capsule_effect_imports(instance_id);
CREATE TABLE IF NOT EXISTS continuity_effect_guards (
 tenant_id TEXT NOT NULL,
 continuity_id TEXT NOT NULL,
 invariant_id TEXT NOT NULL REFERENCES workflow_invariants(id),
 record TEXT NOT NULL,
 PRIMARY KEY (tenant_id,continuity_id,invariant_id),
 FOREIGN KEY (tenant_id,continuity_id) REFERENCES continuity_executions(tenant_id,continuity_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS invariant_results (
    id TEXT PRIMARY KEY,
    invariant_id TEXT NOT NULL REFERENCES workflow_invariants(id),
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(epoch >= 0),
    status TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    record TEXT NOT NULL,
    evaluated_at TEXT NOT NULL,
    UNIQUE(tenant_id, dedupe_key),
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_invariant_results_execution
    ON invariant_results(tenant_id, continuity_id, epoch, evaluated_at DESC);

CREATE TABLE IF NOT EXISTS what_if_runs (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_what_if_runs_execution
    ON what_if_runs(tenant_id, continuity_id, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS live_migrations (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    state TEXT NOT NULL,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_live_migrations_execution
    ON live_migrations(tenant_id, continuity_id, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS compensation_runs (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    state TEXT NOT NULL,
    version INTEGER NOT NULL CHECK(version >= 0),
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_compensation_runs_execution
    ON compensation_runs(tenant_id, continuity_id, created_at DESC, id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_compensation_runs_active
    ON compensation_runs(tenant_id, continuity_id)
    WHERE state IN ('planned', 'running', 'awaiting_verification');

CREATE TABLE IF NOT EXISTS evaluation_scores (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    deferred INTEGER NOT NULL CHECK(deferred IN (0, 1)),
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(tenant_id, dedupe_key),
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_evaluation_scores_execution
    ON evaluation_scores(tenant_id, continuity_id, created_at DESC);

CREATE TABLE IF NOT EXISTS attention_tasks (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    state TEXT NOT NULL,
    assignee TEXT,
    lease_expires_at TEXT,
    deadline TEXT NOT NULL,
    record TEXT NOT NULL,
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_attention_tasks_pending
    ON attention_tasks(tenant_id, deadline, id) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS idx_attention_tasks_lease
    ON attention_tasks(lease_expires_at) WHERE state = 'assigned';

CREATE TABLE IF NOT EXISTS budget_reservations (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(epoch >= 0),
    state TEXT NOT NULL,
    cost_microunits INTEGER NOT NULL CHECK(cost_microunits >= 0),
    wall_time_ms INTEGER NOT NULL CHECK(wall_time_ms >= 0),
    external_calls INTEGER NOT NULL CHECK(external_calls >= 0),
    bytes_transferred INTEGER NOT NULL CHECK(bytes_transferred >= 0),
    energy_millijoules INTEGER NOT NULL CHECK(energy_millijoules >= 0),
    attention_units INTEGER NOT NULL CHECK(attention_units >= 0),
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_budget_reservations_active
    ON budget_reservations(tenant_id, continuity_id, epoch) WHERE state = 'reserved';

CREATE TABLE IF NOT EXISTS federation_receipts (
    tenant_id TEXT NOT NULL,
    peer_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    continuity_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(epoch >= 0),
    envelope_sha256 TEXT NOT NULL CHECK(length(envelope_sha256) = 64),
    accepted_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY (tenant_id, peer_id, message_id),
    FOREIGN KEY (tenant_id, continuity_id)
        REFERENCES continuity_executions(tenant_id, continuity_id)
);
CREATE INDEX IF NOT EXISTS idx_federation_receipts_continuity
    ON federation_receipts(tenant_id, continuity_id, epoch, accepted_at);
CREATE INDEX IF NOT EXISTS idx_federation_receipts_expiry
    ON federation_receipts(expires_at);

-- Backs `acquire_manifest_lock`/`release_manifest_lock`: SQLite has no
-- advisory-lock primitive, so a real row keyed by tenant_id stands in for
-- one. The row's presence/absence is the actual lock state; `locked_at`
-- identifies the holder (release deletes only its own row) and lets acquire
-- reclaim rows abandoned by a crashed holder.
CREATE TABLE IF NOT EXISTS manifest_locks (
    tenant_id TEXT PRIMARY KEY,
    locked_at TEXT NOT NULL
);

-- Authoritative tenant-to-backend placement. There is no implicit/default
-- partition; callers fail closed when a row or registered backend is absent.
CREATE TABLE IF NOT EXISTS tenant_storage_placements (
    tenant_id TEXT PRIMARY KEY,
    backend_id TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(epoch > 0),
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tenant_storage_placements_backend
    ON tenant_storage_placements(backend_id);

-- Federation transport: per-tenant trust registry, outbound calls, and the
-- singleton active-region fence (see migrations/099_federation_transport.sql).
CREATE TABLE IF NOT EXISTS federation_peers (
    tenant_id TEXT NOT NULL,
    peer_id TEXT NOT NULL,
    name TEXT NOT NULL,
    record TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, peer_id),
    UNIQUE (tenant_id, name)
);
CREATE TABLE IF NOT EXISTS federation_calls (
    tenant_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    state TEXT NOT NULL,
    notified INTEGER NOT NULL DEFAULT 0,
    next_poll_at TEXT NOT NULL,
    version INTEGER NOT NULL CHECK(version >= 0),
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, call_id)
);
CREATE INDEX IF NOT EXISTS idx_federation_calls_due
    ON federation_calls(next_poll_at) WHERE notified = 0;
CREATE INDEX IF NOT EXISTS idx_federation_calls_instance
    ON federation_calls(tenant_id, instance_id);
CREATE TABLE IF NOT EXISTS region_fence (
    singleton INTEGER PRIMARY KEY DEFAULT 1 CHECK(singleton = 1),
    active_region TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(epoch >= 1),
    record TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- human_review interactive approval actions (hash of token only).
CREATE TABLE IF NOT EXISTS approval_action_tokens (
    token_hash TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    block_id TEXT NOT NULL,
    choice TEXT NOT NULL,
    channel TEXT NOT NULL,
    recipient TEXT,
    verify_secret_ref TEXT,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    used_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_approval_action_tokens_gate
    ON approval_action_tokens(instance_id, block_id);
CREATE INDEX IF NOT EXISTS idx_approval_action_tokens_expiry
    ON approval_action_tokens(expires_at);

-- Built-in alert rules + evaluator state (version CAS).
CREATE TABLE IF NOT EXISTS alert_rules (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    condition TEXT NOT NULL,
    destination TEXT NOT NULL,
    cooldown_secs INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alert_rules_tenant ON alert_rules(tenant_id, created_at);
CREATE TABLE IF NOT EXISTS alert_rule_state (
    rule_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    version INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

-- Revocable public progress links (hash of token only).
CREATE TABLE IF NOT EXISTS progress_shares (
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    allowed_fields TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    revoked_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_progress_shares_instance
    ON progress_shares(tenant_id, instance_id);

-- Prompt registry (Postgres migration 092): immutable versions + labels.
CREATE TABLE IF NOT EXISTS prompt_versions (
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL CHECK(version > 0),
    content_hash TEXT NOT NULL,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, name, version)
);
CREATE TABLE IF NOT EXISTS prompt_labels (
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL,
    label TEXT NOT NULL,
    version INTEGER NOT NULL,
    canary_version INTEGER,
    canary_percent INTEGER NOT NULL DEFAULT 0 CHECK(canary_percent BETWEEN 0 AND 100),
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, name, label),
    FOREIGN KEY (tenant_id, name, version)
        REFERENCES prompt_versions(tenant_id, name, version),
    FOREIGN KEY (tenant_id, name, canary_version)
        REFERENCES prompt_versions(tenant_id, name, version)
);

-- llm_call response cache (Postgres migration 093). Timestamps are
-- fixed-width RFC 3339 (microseconds, `Z`) so text comparison is ordered.
CREATE TABLE IF NOT EXISTS llm_response_cache (
    tenant_id TEXT NOT NULL,
    cache_key TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    response TEXT NOT NULL,
    embedding TEXT,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    size_bytes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, cache_key)
);
CREATE INDEX IF NOT EXISTS idx_llm_response_cache_partition
    ON llm_response_cache(tenant_id, partition_key, created_at);
CREATE INDEX IF NOT EXISTS idx_llm_response_cache_expiry
    ON llm_response_cache(expires_at);

-- Tenant spend budgets + threshold alerts (Postgres migration 094).
CREATE TABLE IF NOT EXISTS tenant_budgets (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    model TEXT,
    period TEXT NOT NULL CHECK(period IN ('daily', 'monthly')),
    limit_usd REAL NOT NULL CHECK(limit_usd > 0),
    hard_cap INTEGER NOT NULL DEFAULT 1,
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tenant_budgets_tenant ON tenant_budgets(tenant_id);
CREATE TABLE IF NOT EXISTS tenant_budget_alerts (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    budget_id TEXT NOT NULL,
    period_start TEXT NOT NULL,
    threshold_percent INTEGER NOT NULL CHECK(threshold_percent BETWEEN 1 AND 100),
    record TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE (budget_id, period_start, threshold_percent)
);
CREATE INDEX IF NOT EXISTS idx_tenant_budget_alerts_tenant
    ON tenant_budget_alerts(tenant_id, created_at);

-- Sub-tenants (Postgres migration 097). Timestamps are fixed-width RFC 3339
-- (microseconds, `Z`) so text comparison is ordered.
CREATE INDEX IF NOT EXISTS idx_task_instances_sub_tenant
    ON task_instances(tenant_id, sub_tenant, state) WHERE sub_tenant IS NOT NULL;
CREATE TABLE IF NOT EXISTS sub_tenant_limits (
    tenant_id TEXT NOT NULL,
    sub_tenant TEXT NOT NULL,
    max_executions_per_month INTEGER CHECK(max_executions_per_month >= 0),
    max_concurrent INTEGER CHECK(max_concurrent >= 0),
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, sub_tenant)
);
CREATE TABLE IF NOT EXISTS sub_tenant_executions (
    instance_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    sub_tenant TEXT NOT NULL,
    started_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sub_tenant_executions_window
    ON sub_tenant_executions(tenant_id, started_at, sub_tenant);
CREATE INDEX IF NOT EXISTS idx_sub_tenant_executions_sub
    ON sub_tenant_executions(tenant_id, sub_tenant, started_at);
CREATE INDEX IF NOT EXISTS idx_sub_tenant_executions_started
    ON sub_tenant_executions(started_at);
CREATE TABLE IF NOT EXISTS embed_themes (
    tenant_id TEXT PRIMARY KEY,
    record TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
-- Placement policies + global rate budgets (Postgres migration 098).
CREATE TABLE IF NOT EXISTS placement_policies (
    tenant_id TEXT PRIMARY KEY,
    policies TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rate_budgets (
    tenant_id TEXT NOT NULL,
    budget_key TEXT NOT NULL,
    capacity INTEGER NOT NULL CHECK(capacity > 0),
    refill_per_sec REAL NOT NULL CHECK(refill_per_sec > 0),
    tokens REAL NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, budget_key)
);
-- Retention purge of a continuity (L1-01; Postgres migration 102): indexed
-- child deletes and FK checks when the continuity row goes.
CREATE INDEX IF NOT EXISTS idx_execution_capsules_continuity
    ON execution_capsules(tenant_id, continuity_id);
CREATE INDEX IF NOT EXISTS idx_continuation_grants_continuity
    ON continuation_grants(tenant_id, continuity_id);
CREATE INDEX IF NOT EXISTS idx_continuity_stream_frames_continuity
    ON continuity_stream_frames(tenant_id, continuity_id);
CREATE INDEX IF NOT EXISTS idx_attention_tasks_continuity
    ON attention_tasks(tenant_id, continuity_id);
CREATE INDEX IF NOT EXISTS idx_budget_reservations_continuity
    ON budget_reservations(tenant_id, continuity_id);
CREATE INDEX IF NOT EXISTS idx_execution_handoffs_continuity_id
    ON execution_handoffs(continuity_id);
CREATE INDEX IF NOT EXISTS idx_execution_capsules_continuity_id
    ON execution_capsules(continuity_id);
CREATE INDEX IF NOT EXISTS idx_effect_receipts_continuity_id
    ON effect_receipts(continuity_id);
CREATE INDEX IF NOT EXISTS idx_provenance_entries_continuity_id
    ON provenance_entries(continuity_id);
CREATE INDEX IF NOT EXISTS idx_continuity_locations_continuity_id
    ON continuity_locations(continuity_id);
-- Auxiliary retention sweep (Postgres migration 106).
CREATE INDEX IF NOT EXISTS idx_worker_task_attempt_events_created
    ON worker_task_attempt_events(created_at);
CREATE INDEX IF NOT EXISTS idx_mobile_instance_status_terminal_updated
    ON mobile_instance_status(updated_at) WHERE state IN ('completed', 'failed', 'cancelled');
CREATE INDEX IF NOT EXISTS idx_mobile_approval_requests_settled_created
    ON mobile_approval_requests(created_at) WHERE state <> 'pending';
-- Parked-row prune (Postgres migration 111).
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_parked_created
    ON webhook_outbox(created_at) WHERE status = 'parked';
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_parked_delivery
    ON webhook_outbox(delivery_id, created_at DESC, id DESC) WHERE status = 'parked' AND delivery_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_webhook_outbox_parked_inventory
    ON webhook_outbox(id) WHERE status = 'parked';
-- Embed-token revocation + sub-tenant suspension (Postgres migration 115).
CREATE TABLE IF NOT EXISTS sub_tenant_status (
    tenant_id TEXT NOT NULL,
    sub_tenant TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, sub_tenant)
);
CREATE TABLE IF NOT EXISTS embed_revoked_tokens (
    jti TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    revoked_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_embed_revoked_tokens_expires
    ON embed_revoked_tokens(expires_at);
-- Mobile-sync query indexes (Postgres migration 121).
CREATE INDEX IF NOT EXISTS idx_mobile_devices_tenant_registered
    ON mobile_devices(tenant_id, registered_at DESC);
CREATE INDEX IF NOT EXISTS idx_mobile_approvals_tenant_created_id
    ON mobile_approval_requests(tenant_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_mobile_commands_acked_at
    ON mobile_commands(acked_at) WHERE acked_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_mobile_commands_unacked_created
    ON mobile_commands(created_at) WHERE acked_at IS NULL;
-- Freeze a consistent source snapshot before transport publication. Retain a
-- stable identity and encrypted payload for retries after an ambiguous upload.

-- No parent FK: a late upload must remain collectible after source-history purge.
CREATE TABLE IF NOT EXISTS capsule_artifact_retirements (
 artifact_key TEXT PRIMARY KEY,
 tenant_id TEXT NOT NULL,
 capsule_id TEXT NOT NULL,
 next_sweep_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_capsule_artifact_retirement_due
 ON capsule_artifact_retirements(next_sweep_at,artifact_key);

CREATE TABLE IF NOT EXISTS worker_callback_tokens (
 task_id TEXT NOT NULL REFERENCES worker_tasks(id) ON DELETE CASCADE,
 claim_epoch INTEGER NOT NULL CHECK(claim_epoch > 0),
 tenant_id TEXT NOT NULL,
 worker_id TEXT NOT NULL,
 token TEXT NOT NULL UNIQUE CHECK(length(token) = 64),
 expires_at TEXT NOT NULL,
 PRIMARY KEY (task_id, claim_epoch)
);

CREATE TABLE IF NOT EXISTS capsule_source_cuts (
 capsule_id TEXT PRIMARY KEY,
 tenant_id TEXT NOT NULL,
 continuity_id TEXT NOT NULL,
 epoch INTEGER NOT NULL,
 source_instance_id TEXT NOT NULL,
 source_runtime_id TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('captured','sealed','aborted','acknowledged','retired')),
 request TEXT NOT NULL,
 snapshot TEXT,
 manifest TEXT,
 sealed_payload BLOB,
 acknowledgement TEXT,
 created_at TEXT NOT NULL,
 FOREIGN KEY(tenant_id,continuity_id) REFERENCES continuity_executions(tenant_id,continuity_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_capsule_source_cut_active
 ON capsule_source_cuts(tenant_id,continuity_id,epoch) WHERE state IN ('captured','sealed');
CREATE INDEX IF NOT EXISTS idx_capsule_source_cut_instance
 ON capsule_source_cuts(source_instance_id) WHERE state IN ('captured','sealed');

"#;

/// Current bundled schema version. Bump when the `SCHEMA` string above is
/// edited in a non-idempotent way (e.g. adding a new column whose default
/// matters for code that reads the column).
pub(super) const SCHEMA_VERSION: i64 = 101;

pub(super) const WASM_RETIREMENT_TRIGGERS: &str = "
CREATE TRIGGER IF NOT EXISTS guard_sequence_wasm_artifacts
BEFORE INSERT ON sequences
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'WASM artifact was retired; upload it before referencing it')
        WHERE EXISTS (SELECT 1 FROM wasm_artifact_retirements
            WHERE tenant_id=NEW.tenant_id AND retired=1 AND EXISTS (SELECT 1 FROM json_tree(json_array(json(NEW.blocks),json(NEW.on_failure),json(NEW.on_cancel))) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest)));
    DELETE FROM wasm_artifact_retirements
        WHERE tenant_id=NEW.tenant_id AND retired=0 AND EXISTS (SELECT 1 FROM json_tree(json_array(json(NEW.blocks),json(NEW.on_failure),json(NEW.on_cancel))) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest));
END;
CREATE TRIGGER IF NOT EXISTS guard_sequence_edit_wasm_artifacts
BEFORE UPDATE OF blocks,on_failure,on_cancel,tenant_id ON sequences
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'WASM artifact was retired; upload it before referencing it')
        WHERE EXISTS (SELECT 1 FROM wasm_artifact_retirements
            WHERE tenant_id=NEW.tenant_id AND retired=1 AND EXISTS (SELECT 1 FROM json_tree(json_array(json(NEW.blocks),json(NEW.on_failure),json(NEW.on_cancel))) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest)));
    DELETE FROM wasm_artifact_retirements
        WHERE tenant_id=NEW.tenant_id AND retired=0 AND EXISTS (SELECT 1 FROM json_tree(json_array(json(NEW.blocks),json(NEW.on_failure),json(NEW.on_cancel))) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest));
END;
CREATE TRIGGER IF NOT EXISTS guard_plugin_wasm_artifacts
BEFORE INSERT ON plugins
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'WASM artifact was retired; upload it before referencing it')
        WHERE EXISTS (SELECT 1 FROM wasm_artifact_retirements
            WHERE tenant_id=NEW.tenant_id AND retired=1 AND EXISTS (SELECT 1 FROM json_tree(json_array(NEW.source)) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest)));
    DELETE FROM wasm_artifact_retirements
        WHERE tenant_id=NEW.tenant_id AND retired=0 AND EXISTS (SELECT 1 FROM json_tree(json_array(NEW.source)) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest));
END;
CREATE TRIGGER IF NOT EXISTS guard_plugin_edit_wasm_artifacts
BEFORE UPDATE OF source,tenant_id ON plugins
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'WASM artifact was retired; upload it before referencing it')
        WHERE EXISTS (SELECT 1 FROM wasm_artifact_retirements
            WHERE tenant_id=NEW.tenant_id AND retired=1 AND EXISTS (SELECT 1 FROM json_tree(json_array(NEW.source)) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest)));
    DELETE FROM wasm_artifact_retirements
        WHERE tenant_id=NEW.tenant_id AND retired=0 AND EXISTS (SELECT 1 FROM json_tree(json_array(NEW.source)) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest));
END;
CREATE TRIGGER IF NOT EXISTS guard_injection_wasm_artifacts
BEFORE INSERT ON injected_blocks
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'WASM artifact was retired; upload it before referencing it')
        WHERE EXISTS (SELECT 1 FROM wasm_artifact_retirements
            WHERE tenant_id=(SELECT tenant_id FROM task_instances WHERE id=NEW.instance_id) AND retired=1 AND EXISTS (SELECT 1 FROM json_tree(NEW.blocks) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest)));
    DELETE FROM wasm_artifact_retirements
        WHERE tenant_id=(SELECT tenant_id FROM task_instances WHERE id=NEW.instance_id) AND retired=0 AND EXISTS (SELECT 1 FROM json_tree(NEW.blocks) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest));
END;
CREATE TRIGGER IF NOT EXISTS guard_injection_edit_wasm_artifacts
BEFORE UPDATE OF blocks,instance_id ON injected_blocks
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'WASM artifact was retired; upload it before referencing it')
        WHERE EXISTS (SELECT 1 FROM wasm_artifact_retirements
            WHERE tenant_id=(SELECT tenant_id FROM task_instances WHERE id=NEW.instance_id) AND retired=1 AND EXISTS (SELECT 1 FROM json_tree(NEW.blocks) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest)));
    DELETE FROM wasm_artifact_retirements
        WHERE tenant_id=(SELECT tenant_id FROM task_instances WHERE id=NEW.instance_id) AND retired=0 AND EXISTS (SELECT 1 FROM json_tree(NEW.blocks) v
        WHERE v.value IN ('wasm-artifact:sha256:' || wasm_artifact_retirements.digest,
                          'wasm://wasm-artifact:sha256:' || wasm_artifact_retirements.digest));
END;
";

pub(super) const READONLY_HISTORY_TRIGGER: &str = "
CREATE TRIGGER IF NOT EXISTS readonly_instance_history_state
BEFORE UPDATE OF state ON task_instances
FOR EACH ROW WHEN NEW.state IS NOT OLD.state AND EXISTS (
    SELECT 1 FROM readonly_instance_history WHERE instance_id = OLD.id
)
BEGIN
    SELECT RAISE(ABORT, 'archived instance history cannot change state');
END;";

pub(super) const MIGRATION_SIGNAL_CUT_TRIGGER: &str = "
CREATE TRIGGER IF NOT EXISTS migration_signal_source_cut
BEFORE INSERT ON signal_inbox
FOR EACH ROW WHEN EXISTS (
    SELECT 1 FROM cloud_migration_signal_cuts WHERE instance_id = NEW.instance_id
)
BEGIN
    SELECT RAISE(ABORT, 'source signal intake is closed for migration');
END;";

pub(super) const CRON_MIGRATION_TRIGGERS: &str = "
CREATE TRIGGER IF NOT EXISTS cron_migration_retired_occurrence
BEFORE INSERT ON task_instances
FOR EACH ROW WHEN substr(NEW.idempotency_key,1,5)='cron:'
 AND EXISTS (SELECT 1 FROM cron_migration_sources
             WHERE schedule_id=substr(NEW.idempotency_key,6,36) AND tenant_id=NEW.tenant_id)
BEGIN
    SELECT RAISE(ABORT,'cron schedule is fenced for migration');
END;
CREATE TRIGGER IF NOT EXISTS cron_migration_retired_schedule
BEFORE UPDATE OF enabled ON cron_schedules
FOR EACH ROW WHEN NEW.enabled=1 AND EXISTS (
    SELECT 1 FROM cron_migration_sources WHERE schedule_id=OLD.id
)
BEGIN
    SELECT RAISE(ABORT,'cron schedule is fenced for migration');
END;";

pub(super) const DEADLINE_CLEAR_TRIGGER: &str = "
CREATE TRIGGER IF NOT EXISTS clear_inactive_instance_deadlines
AFTER UPDATE OF state ON task_instances FOR EACH ROW WHEN NEW.state <> 'waiting'
BEGIN
    UPDATE task_instances SET deadline_at=NULL WHERE id=NEW.id AND deadline_at IS NOT NULL;
    DELETE FROM instance_deadlines WHERE instance_id=NEW.id;
END;";

pub(super) const AWAIT_CANCEL_TRIGGER: &str = r"
CREATE TRIGGER IF NOT EXISTS cancel_inactive_instance_awaits
AFTER UPDATE OF state,context ON task_instances
FOR EACH ROW WHEN NEW.state IN ('completed','failed','cancelled')
 OR json_extract(NEW.context,'$.runtime.run_id') IS NOT json_extract(OLD.context,'$.runtime.run_id')
BEGIN
    UPDATE instance_awaits SET status='cancelled',
      record=json_set(record,'$.status','cancelled','$.resolved_at',strftime('%Y-%m-%dT%H:%M:%fZ','now'))
    WHERE instance_id=NEW.id AND status='pending';
END;
";
