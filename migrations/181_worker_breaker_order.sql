-- Ordinary transitions and accepted worker reports share a durable key order.
CREATE TABLE circuit_breaker_order (
    tenant_id TEXT NOT NULL, handler TEXT NOT NULL,
    allocated_generation BIGINT NOT NULL DEFAULT 0,
    applied_generation BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY(tenant_id,handler),
    CHECK(allocated_generation >= applied_generation AND applied_generation >= 0)
);
ALTER TABLE worker_report_intents ADD COLUMN breaker_generation BIGINT NOT NULL DEFAULT 0;
WITH numbered AS (
    SELECT id,ROW_NUMBER() OVER(PARTITION BY tenant_id,record->'scope'->>'handler' ORDER BY created_at,id) AS generation
    FROM worker_report_intents
)
UPDATE worker_report_intents r SET breaker_generation=n.generation FROM numbered n WHERE r.id=n.id;
INSERT INTO circuit_breaker_order(tenant_id,handler,allocated_generation)
SELECT tenant_id,record->'scope'->>'handler',MAX(breaker_generation) FROM worker_report_intents GROUP BY tenant_id,record->'scope'->>'handler';
-- Existing Open rows predate ordering metadata. Conservatively retain them over
-- pre-upgrade pending reports; no historical transition order is invented.
INSERT INTO circuit_breaker_order(tenant_id,handler,allocated_generation,applied_generation)
SELECT tenant_id,handler,1,1 FROM circuit_breakers
ON CONFLICT(tenant_id,handler) DO UPDATE SET
    allocated_generation=circuit_breaker_order.allocated_generation+1,
    applied_generation=circuit_breaker_order.allocated_generation+1;
CREATE INDEX idx_worker_report_native_pending ON worker_report_intents(tenant_id,instance_id) WHERE NOT acked;
CREATE INDEX idx_worker_report_continuity_pending ON worker_report_intents(tenant_id,continuity_id) WHERE NOT acked;
CREATE INDEX idx_worker_report_accounting_order ON worker_report_intents(tenant_id,(record->'scope'->>'handler'),breaker_generation) WHERE NOT breaker_applied;
