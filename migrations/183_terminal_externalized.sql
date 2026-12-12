-- Frozen payload evidence belongs to the terminal generation, never live reads.
-- Existing snapshots cannot be safely backfilled from mutable reference rows.
CREATE FUNCTION capture_terminal_externalized() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.record := NEW.record || jsonb_build_object('externalized',COALESCE((
        SELECT jsonb_agg(jsonb_build_object('ref_key',e.ref_key,'payload',e.payload,
            'payload_hex',encode(e.payload_bytes,'hex'),'compression',e.compression))
        FROM externalized_state e WHERE e.instance_id=NEW.instance_id
    ),'[]'::jsonb));
    RETURN NEW;
END;
$$;
CREATE TRIGGER capture_terminal_externalized BEFORE INSERT ON terminal_snapshots
FOR EACH ROW EXECUTE FUNCTION capture_terminal_externalized();
