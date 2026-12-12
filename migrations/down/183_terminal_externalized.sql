-- Removing capture while retained payload evidence remains would permit an
-- older executor to dispatch unresolved reference markers. Require explicit
-- archival/drain rather than silently downgrade those records.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM terminal_snapshots WHERE record ? 'externalized') THEN
        RAISE EXCEPTION 'cannot downgrade with frozen externalized terminal evidence; archive retained terminal snapshots first';
    END IF;
END $$;
DROP TRIGGER capture_terminal_externalized ON terminal_snapshots;
DROP FUNCTION capture_terminal_externalized();
