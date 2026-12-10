-- run by the database owner on an empty database. the app connects as
-- pg2tdb_app, which may only read, append an event, and add runs and mark
-- live runs withdrawn for the event its transaction appends, all within the
-- tenant named by the transaction-local setting app.tenant.

DO $$
BEGIN
    CREATE ROLE pg2tdb_app NOLOGIN;
EXCEPTION WHEN duplicate_object THEN
    NULL;
END
$$;

CREATE FUNCTION current_tenant() RETURNS bigint
LANGUAGE sql STABLE
RETURN nullif(current_setting('app.tenant', true), '')::bigint;

CREATE TABLE tenants (
    id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL UNIQUE CHECK (name <> '')
);

-- id numbers each tenant's events 1, 2, 3, ... without gaps; commits take
-- the next number under a per-tenant lock, so numbers follow commit order
CREATE TABLE events (
    tenant          bigint NOT NULL DEFAULT current_tenant()
        REFERENCES tenants,
    id              bigint NOT NULL CHECK (id > 0),
    committed_at    timestamptz NOT NULL CHECK (isfinite(committed_at)),
    source          text NOT NULL CHECK (source <> ''),
    -- the client's name for the request, if it gave one, and a SHA-256
    -- hash of the request as py2tdb.store._request_hash computes it
    idempotency_key text CHECK (idempotency_key <> ''),
    request_hash    bytea,
    -- the transaction that committed the event; only it may write the
    -- event's rows
    xact            xid8 NOT NULL DEFAULT pg_current_xact_id(),
    CHECK ((idempotency_key IS NULL) = (request_hash IS NULL)),
    PRIMARY KEY (tenant, id),
    UNIQUE (tenant, idempotency_key)
);

CREATE INDEX events_by_time ON events (tenant, committed_at);

CREATE FUNCTION newest_event() RETURNS bigint
LANGUAGE sql STABLE
RETURN (SELECT max(id) FROM events WHERE tenant = current_tenant());

-- the event this transaction committed, if it is the newest
CREATE FUNCTION open_event() RETURNS bigint
LANGUAGE sql STABLE
RETURN (
    SELECT id FROM events
    WHERE tenant = current_tenant() AND id = newest_event()
      AND xact = pg_current_xact_id()
);

CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE EXTENSION IF NOT EXISTS vector;

-- a value of kind 'delete' is no value
CREATE TYPE value_kind AS ENUM ('bool', 'int', 'float', 'str', 'delete');

-- a run: key's value from valid until the key's next run starts. added is
-- the event that recorded it; withdrawn, if set, the event that replaced,
-- moved or removed it, or merged it into an equal run before it. the run
-- counts at the events from added up to, not including, withdrawn.
CREATE TABLE runs (
    tenant      bigint NOT NULL DEFAULT current_tenant(),
    -- byte order, so key order in SQL matches Python's string order
    key         text COLLATE "C" NOT NULL CHECK (key <> ''),
    valid       timestamptz NOT NULL CHECK (isfinite(valid)),
    added       bigint NOT NULL,
    withdrawn   bigint CHECK (withdrawn > added),
    kind        value_kind NOT NULL,
    bool_value  boolean,
    int_value   bigint,
    float_value double precision
        CHECK (float_value NOT IN ('NaN', 'Infinity', '-Infinity')),
    str_value   text,
    PRIMARY KEY (tenant, key, valid, added),
    FOREIGN KEY (tenant, added) REFERENCES events,
    FOREIGN KEY (tenant, withdrawn) REFERENCES events,
    CHECK ((kind = 'bool') = (bool_value IS NOT NULL)
       AND (kind = 'int') = (int_value IS NOT NULL)
       AND (kind = 'float') = (float_value IS NOT NULL)
       AND (kind = 'str') = (str_value IS NOT NULL)),
    -- at most one run of a key starts at a valid time at any event
    EXCLUDE USING gist (
        tenant WITH =, key WITH =, valid WITH =,
        int8range(added, withdrawn) WITH &&
    )
);

-- "key: value" of a run with a value, embedded by py2tdb.embedding.MODEL.
-- written with the run when the app has search on, and later by
-- `python -m py2tdb.embedding` otherwise.
CREATE TABLE embeddings (
    tenant    bigint NOT NULL DEFAULT current_tenant(),
    key       text COLLATE "C" NOT NULL,
    valid     timestamptz NOT NULL,
    added     bigint NOT NULL,
    embedding vector(384) NOT NULL,
    PRIMARY KEY (tenant, key, valid, added),
    FOREIGN KEY (tenant, key, valid, added) REFERENCES runs
);

-- the app writes rows only for the event its transaction commits, so what
-- an event reads never changes once it is committed
ALTER TABLE events ENABLE ROW LEVEL SECURITY;
ALTER TABLE runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE embeddings ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_tenant ON events FOR SELECT
    USING (tenant = current_tenant());
CREATE POLICY next_event ON events FOR INSERT
    WITH CHECK (
        tenant = current_tenant() AND id = coalesce(newest_event(), 0) + 1
        AND xact = pg_current_xact_id()
    );
CREATE POLICY own_tenant ON runs FOR SELECT
    USING (tenant = current_tenant());
CREATE POLICY add ON runs FOR INSERT
    WITH CHECK (
        tenant = current_tenant() AND added = open_event()
        AND withdrawn IS NULL
    );
CREATE POLICY withdraw ON runs FOR UPDATE
    USING (tenant = current_tenant() AND withdrawn IS NULL)
    WITH CHECK (withdrawn = open_event());
CREATE POLICY own_tenant ON embeddings FOR SELECT
    USING (tenant = current_tenant());
CREATE POLICY add ON embeddings FOR INSERT
    WITH CHECK (tenant = current_tenant() AND added = open_event());

GRANT SELECT, INSERT ON events, runs, embeddings TO pg2tdb_app;
GRANT UPDATE (withdrawn) ON runs TO pg2tdb_app;

-- API keys are stored as SHA-256 hashes; a key is shown once, by
-- create_api_key. the app can only resolve a key, through api_key_tenant.
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE api_keys (
    id       bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant   bigint NOT NULL REFERENCES tenants,
    writable boolean NOT NULL,
    hash     bytea NOT NULL UNIQUE
);

CREATE FUNCTION create_api_key(tenant bigint, writable boolean) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    key text := '2tdb_' || encode(gen_random_bytes(32), 'hex');
BEGIN
    INSERT INTO api_keys (tenant, writable, hash)
    VALUES (tenant, writable, sha256(convert_to(key, 'UTF8')));
    RETURN key;
END
$$;

REVOKE EXECUTE ON FUNCTION create_api_key FROM PUBLIC;

CREATE FUNCTION api_key_tenant(
    key text, OUT tenant bigint, OUT writable boolean
)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public, pg_temp
RETURN (
    SELECT (k.tenant, k.writable) FROM api_keys k
    WHERE k.hash = sha256(convert_to(key, 'UTF8'))
);

REVOKE EXECUTE ON FUNCTION api_key_tenant FROM PUBLIC;
GRANT EXECUTE ON FUNCTION api_key_tenant TO pg2tdb_app;

-- erasure is for data that must not be kept, and runs as the database owner.
-- erase_key returns the event recording the erasure. the hashes of the
-- requests that changed the key could confirm a guess at an erased value, so
-- they become empty, and a retry of such a request fails as a reused
-- idempotency key.
CREATE FUNCTION erase_key(tenant_id bigint, erased text) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    event_id bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(tenant_id);
    IF NOT EXISTS (
        SELECT FROM runs WHERE tenant = tenant_id AND key = erased
    ) THEN
        RAISE EXCEPTION 'tenant % has no key %', tenant_id, erased;
    END IF;
    UPDATE events SET request_hash = ''
    WHERE tenant = tenant_id AND request_hash IS NOT NULL AND id IN (
        SELECT added FROM runs WHERE tenant = tenant_id AND key = erased
        UNION
        SELECT withdrawn FROM runs WHERE tenant = tenant_id AND key = erased
    );
    DELETE FROM embeddings WHERE tenant = tenant_id AND key = erased;
    DELETE FROM runs WHERE tenant = tenant_id AND key = erased;
    INSERT INTO events (tenant, id, committed_at, source)
    SELECT tenant_id, max(id) + 1,
           greatest(clock_timestamp(), max(committed_at)),
           'erased key ' || erased
    FROM events WHERE tenant = tenant_id
    RETURNING id INTO event_id;
    RETURN event_id;
END
$$;

-- deletes a tenant with its history and API keys, leaving no record
CREATE FUNCTION erase_tenant(tenant_id bigint) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(tenant_id);
    DELETE FROM embeddings WHERE tenant = tenant_id;
    DELETE FROM runs WHERE tenant = tenant_id;
    DELETE FROM events WHERE tenant = tenant_id;
    DELETE FROM api_keys WHERE tenant = tenant_id;
    DELETE FROM tenants WHERE id = tenant_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no tenant %', tenant_id;
    END IF;
END
$$;

REVOKE EXECUTE ON FUNCTION erase_key, erase_tenant FROM PUBLIC;
