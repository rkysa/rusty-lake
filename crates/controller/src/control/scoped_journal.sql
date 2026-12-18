-- Install once in a fresh database using a migration role, not the serving login.
CREATE SCHEMA warehouse_journal;
CREATE TABLE warehouse_journal.owner (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version integer NOT NULL CHECK (version = 1),
    epoch bigint NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    -- Flight endpoint of the current owner, recorded only with write forwarding.
    address text
);
INSERT INTO warehouse_journal.owner(version) VALUES (1);

CREATE TABLE warehouse_journal.bindings (
    warehouse_uuid uuid PRIMARY KEY,
    warehouse_id text NOT NULL UNIQUE,
    catalog_root text NOT NULL UNIQUE,
    catalog_generation text NOT NULL UNIQUE
);

CREATE TABLE warehouse_journal.operations (
    warehouse_uuid uuid NOT NULL REFERENCES warehouse_journal.bindings(warehouse_uuid),
    id text NOT NULL,
    payload jsonb NOT NULL,
    request_id text GENERATED ALWAYS AS (payload->>'request_id') STORED,
    state text GENERATED ALWAYS AS (payload->>'state') STORED NOT NULL,
    destination jsonb GENERATED ALWAYS AS (payload->'key') STORED NOT NULL,
    PRIMARY KEY (warehouse_uuid, id),
    UNIQUE (warehouse_uuid, request_id),
    CHECK ((id = payload->>'id' AND jsonb_typeof(payload->'owner') = 'string'
        AND jsonb_typeof(payload->'intent'->'kind') = 'string'
        AND jsonb_array_length(payload->'key') = 3
        AND ((state = 'pending' AND payload->'rows' = 'null'::jsonb) OR
             (state = 'committed' AND jsonb_typeof(payload->'rows') = 'number'
              AND (payload->>'rows')::bigint >= 0))) IS TRUE)
);
CREATE UNIQUE INDEX one_pending_destination ON warehouse_journal.operations(warehouse_uuid, destination)
    WHERE state = 'pending';
CREATE INDEX pending_operations ON warehouse_journal.operations(warehouse_uuid, id)
    WHERE state = 'pending';

-- The serving role may update payload only to record a pending operation's
-- outcome. Neither its original identity nor an existing receipt can change.
CREATE FUNCTION warehouse_journal.check_receipt() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF OLD.state <> 'pending' OR NEW.payload->>'state' IS DISTINCT FROM 'committed'
       OR (OLD.payload - 'state' - 'rows') IS DISTINCT FROM (NEW.payload - 'state' - 'rows') THEN
        RAISE EXCEPTION 'invalid journal transition';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER check_receipt BEFORE UPDATE ON warehouse_journal.operations
    FOR EACH ROW EXECUTE FUNCTION warehouse_journal.check_receipt();
