-- Remove scheduler wake notification triggers and their function; durable work remains in its tables.
DROP TRIGGER IF EXISTS orch8_scheduler_wake_signal ON signal_inbox;
DROP TRIGGER IF EXISTS orch8_scheduler_wake_update ON task_instances;
DROP TRIGGER IF EXISTS orch8_scheduler_wake_insert ON task_instances;
DROP FUNCTION IF EXISTS orch8_scheduler_wake_hint();
