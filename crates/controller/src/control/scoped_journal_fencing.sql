-- Optional upgrade after SCOPED_JOURNAL_SQL; run once with the migration role.
-- Lets the journal owner record that a write whose writer is gone can never
-- publish ('fenced'), so its barrier clears. Existing records are unchanged.
ALTER TABLE warehouse_journal.operations DROP CONSTRAINT operations_check;
ALTER TABLE warehouse_journal.operations ADD CONSTRAINT operations_receipt
    CHECK ((id = payload->>'id' AND jsonb_typeof(payload->'owner') = 'string'
        AND jsonb_typeof(payload->'intent'->'kind') = 'string'
        AND jsonb_array_length(payload->'key') = 3
        AND ((state IN ('pending', 'fenced') AND payload->'rows' = 'null'::jsonb) OR
             (state = 'committed' AND jsonb_typeof(payload->'rows') = 'number'
              AND (payload->>'rows')::bigint >= 0))) IS TRUE);

-- A pending operation may become committed or fenced, once.
CREATE OR REPLACE FUNCTION warehouse_journal.check_receipt() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF OLD.state <> 'pending' OR NEW.payload->>'state' IS NULL
       OR NEW.payload->>'state' NOT IN ('committed', 'fenced')
       OR (OLD.payload - 'state' - 'rows') IS DISTINCT FROM (NEW.payload - 'state' - 'rows') THEN
        RAISE EXCEPTION 'invalid journal transition';
    END IF;
    RETURN NEW;
END $$;
