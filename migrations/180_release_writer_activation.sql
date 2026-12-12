-- An explicit maintenance cutover: preparation is additive, activation is permanent.
CREATE TABLE engine_release_activation (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK(singleton),
    min_writer_protocol INTEGER NOT NULL CHECK(min_writer_protocol=1),
    active BOOLEAN NOT NULL DEFAULT FALSE,
    activated_at TIMESTAMPTZ
);
INSERT INTO engine_release_activation(singleton,min_writer_protocol,active,activated_at)
SELECT TRUE,1,fresh,CASE WHEN fresh THEN clock_timestamp() ELSE NULL END
FROM (SELECT COALESCE(current_setting('orch8.release_fresh_schema',TRUE),'')='1'
 AND NOT EXISTS(SELECT 1 FROM task_instances)
 AND NOT EXISTS(SELECT 1 FROM cluster_nodes) AS fresh) AS initial;

CREATE FUNCTION fence_release_writer() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE enabled BOOLEAN;
BEGIN
    -- Row locking defeats a pre-activation REPEATABLE READ snapshot: it must
    -- see the activated row or receive a serialization failure, never bypass.
    SELECT active INTO enabled FROM engine_release_activation WHERE singleton FOR SHARE;
    IF NOT FOUND THEN RAISE EXCEPTION 'release activation record is not visible; restart old transaction'; END IF;
    IF enabled AND current_setting('orch8.writer_protocol',TRUE) IS DISTINCT FROM '1' THEN
        RAISE EXCEPTION 'writer protocol 1 required; old engine writers must stay stopped after activation';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
DO $$
DECLARE table_name TEXT;
BEGIN
    FOREACH table_name IN ARRAY ARRAY['task_instances','block_outputs','execution_tree','signal_inbox','worker_tasks','effect_receipts','cluster_nodes']
    LOOP
        EXECUTE format('CREATE TRIGGER release_writer_fence BEFORE INSERT OR UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION fence_release_writer()',table_name);
    END LOOP;
END;
$$;
CREATE FUNCTION protect_release_activation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('orch8.writer_protocol',TRUE) IS DISTINCT FROM '1' THEN
        RAISE EXCEPTION 'writer protocol 1 required to activate release';
    END IF;
    IF TG_OP='DELETE' OR (OLD.active AND NOT NEW.active) THEN
        RAISE EXCEPTION 'release activation is permanent; restore an offline backup for downgrade';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER protect_release_activation BEFORE UPDATE OR DELETE ON engine_release_activation
    FOR EACH ROW EXECUTE FUNCTION protect_release_activation();
