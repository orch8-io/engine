-- Acceptance/resolution inserts this intent in its existing transaction.
-- Payloads may contain sealed log/provenance metadata; routing fields stay queryable.
CREATE TABLE worker_report_intents (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    task_id UUID NOT NULL,
    instance_id UUID NOT NULL,
    claim_epoch BIGINT NOT NULL CHECK(claim_epoch >= 0),
    kind TEXT NOT NULL CHECK(kind IN ('completed','failed')),
    continuity_id UUID REFERENCES continuity_executions(continuity_id),
    record JSONB NOT NULL,
    report_applied BOOLEAN NOT NULL DEFAULT FALSE,
    breaker_applied BOOLEAN NOT NULL,
    acked BOOLEAN NOT NULL DEFAULT FALSE,
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE(task_id,claim_epoch,kind)
);
CREATE INDEX idx_worker_report_pending ON worker_report_intents(created_at,id) WHERE NOT acked;
