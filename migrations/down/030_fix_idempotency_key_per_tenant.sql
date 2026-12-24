-- Rollback for 030_fix_idempotency_key_per_tenant
-- Drop the per-tenant composite unique index and restore the original
-- single-column unique constraint from migration 010.
DROP INDEX IF EXISTS uq_task_instances_tenant_idempotency;
DO $$ BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'task_instances'::regclass
          AND contype = 'u'
          AND array_length(conkey, 1) = 1
          AND conkey[1] = (
              SELECT attnum FROM pg_attribute
              WHERE attrelid = 'task_instances'::regclass
                AND attname = 'idempotency_key'
          )
    ) THEN
        CREATE UNIQUE INDEX idx_instances_idempotency
            ON task_instances (tenant_id, idempotency_key)
            WHERE idempotency_key IS NOT NULL;
    END IF;
END $$;
