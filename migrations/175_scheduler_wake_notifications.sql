-- Empty wake hints are delivered by PostgreSQL only after commit. The trigger
-- covers existing/older writers as well as InstanceTx; payloads contain no IDs.
CREATE OR REPLACE FUNCTION orch8_scheduler_wake_hint() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('orch8_scheduler_wake_' || md5(current_database() || ':' || TG_TABLE_SCHEMA), '');
    RETURN NULL;
END;
$$;

CREATE TRIGGER orch8_scheduler_wake_insert
AFTER INSERT ON task_instances
FOR EACH STATEMENT EXECUTE FUNCTION orch8_scheduler_wake_hint();

CREATE TRIGGER orch8_scheduler_wake_update
AFTER UPDATE ON task_instances
FOR EACH STATEMENT EXECUTE FUNCTION orch8_scheduler_wake_hint();

CREATE TRIGGER orch8_scheduler_wake_signal
AFTER INSERT ON signal_inbox
FOR EACH STATEMENT EXECUTE FUNCTION orch8_scheduler_wake_hint();
