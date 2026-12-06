-- run by the database owner on an empty database. the app connects as
-- pg2tdb_app, which may only read and append, and only within the tenant
-- named by the transaction-local setting app.tenant.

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

-- seq numbers each tenant's events 1, 2, 3, ... without gaps; commits take
-- the next number under a per-tenant lock, so numbers follow commit order
CREATE TABLE events (
    tenant          bigint NOT NULL DEFAULT current_tenant()
        REFERENCES tenants,
    seq             bigint NOT NULL CHECK (seq > 0),
    committed_at    timestamptz NOT NULL CHECK (isfinite(committed_at)),
    source          text NOT NULL CHECK (source <> ''),
    -- the client's name for the request, if it gave one, and a SHA-256
    -- hash of the request as py2tdb.store._request_hash computes it
    idempotency_key text CHECK (idempotency_key <> ''),
    request_hash    bytea,
    CHECK ((idempotency_key IS NULL) = (request_hash IS NULL)),
    PRIMARY KEY (tenant, seq),
    UNIQUE (tenant, idempotency_key)
);

CREATE INDEX events_by_time ON events (tenant, committed_at);

CREATE EXTENSION IF NOT EXISTS vector;

-- a value of kind 'delete' is no value
CREATE TYPE value_kind AS ENUM ('bool', 'int', 'float', 'str', 'delete');

CREATE TYPE edit_op AS ENUM ('set', 'move', 'remove');

-- the edits each event applied, as written
CREATE TABLE edits (
    tenant      bigint NOT NULL DEFAULT current_tenant(),
    seq         bigint NOT NULL,
    position    integer NOT NULL CHECK (position >= 0),
    op          edit_op NOT NULL,
    key         text COLLATE "C" NOT NULL CHECK (key <> ''),
    valid       timestamptz NOT NULL CHECK (isfinite(valid)),
    moved_to    timestamptz CHECK (isfinite(moved_to)),
    kind        value_kind,
    bool_value  boolean,
    int_value   bigint,
    float_value double precision
        CHECK (float_value NOT IN ('NaN', 'Infinity', '-Infinity')),
    str_value   text,
    PRIMARY KEY (tenant, seq, position),
    FOREIGN KEY (tenant, seq) REFERENCES events,
    CHECK ((op = 'move') = (moved_to IS NOT NULL)),
    CHECK ((op = 'set') = (kind IS NOT NULL)),
    CHECK ((kind IS NOT DISTINCT FROM 'bool') = (bool_value IS NOT NULL)
       AND (kind IS NOT DISTINCT FROM 'int') = (int_value IS NOT NULL)
       AND (kind IS NOT DISTINCT FROM 'float') = (float_value IS NOT NULL)
       AND (kind IS NOT DISTINCT FROM 'str') = (str_value IS NOT NULL))
);

CREATE INDEX edits_by_key ON edits (tenant, key, seq);

-- a run: key's value from valid until the key's next run starts. a row
-- counts from event seq until a removal names it.
CREATE TABLE changes (
    tenant      bigint NOT NULL DEFAULT current_tenant(),
    -- byte order, so key order in SQL matches Python's string order
    key         text COLLATE "C" NOT NULL CHECK (key <> ''),
    valid       timestamptz NOT NULL CHECK (isfinite(valid)),
    seq         bigint NOT NULL,
    kind        value_kind NOT NULL,
    bool_value  boolean,
    int_value   bigint,
    float_value double precision
        CHECK (float_value NOT IN ('NaN', 'Infinity', '-Infinity')),
    str_value   text,
    PRIMARY KEY (tenant, key, valid, seq),
    FOREIGN KEY (tenant, seq) REFERENCES events,
    CHECK ((kind = 'bool') = (bool_value IS NOT NULL)
       AND (kind = 'int') = (int_value IS NOT NULL)
       AND (kind = 'float') = (float_value IS NOT NULL)
       AND (kind = 'str') = (str_value IS NOT NULL))
);

-- a run that stopped counting at event removed_seq: replaced, moved,
-- removed, or merged into an equal run before it
CREATE TABLE removals (
    tenant      bigint NOT NULL DEFAULT current_tenant(),
    key         text COLLATE "C" NOT NULL,
    valid       timestamptz NOT NULL,
    seq         bigint NOT NULL,
    removed_seq bigint NOT NULL,
    PRIMARY KEY (tenant, key, valid, seq),
    FOREIGN KEY (tenant, key, valid, seq) REFERENCES changes,
    FOREIGN KEY (tenant, removed_seq) REFERENCES events,
    CHECK (removed_seq > seq)
);

-- "key: value" of a run with a value, embedded by py2tdb.embedding.MODEL.
-- written with the run when the app has search on, and later by
-- `python -m py2tdb.embedding` otherwise.
CREATE TABLE embeddings (
    tenant    bigint NOT NULL DEFAULT current_tenant(),
    key       text COLLATE "C" NOT NULL,
    valid     timestamptz NOT NULL,
    seq       bigint NOT NULL,
    embedding vector(384) NOT NULL,
    PRIMARY KEY (tenant, key, valid, seq),
    FOREIGN KEY (tenant, key, valid, seq) REFERENCES changes
);

ALTER TABLE events ENABLE ROW LEVEL SECURITY;
ALTER TABLE edits ENABLE ROW LEVEL SECURITY;
ALTER TABLE changes ENABLE ROW LEVEL SECURITY;
ALTER TABLE removals ENABLE ROW LEVEL SECURITY;
ALTER TABLE embeddings ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_tenant ON events USING (tenant = current_tenant());
CREATE POLICY own_tenant ON edits USING (tenant = current_tenant());
CREATE POLICY own_tenant ON changes USING (tenant = current_tenant());
CREATE POLICY own_tenant ON removals USING (tenant = current_tenant());
CREATE POLICY own_tenant ON embeddings USING (tenant = current_tenant());

GRANT SELECT, INSERT ON events, edits, changes, removals, embeddings
    TO pg2tdb_app;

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
-- requests that edited the key could confirm a guess at an erased value, so
-- they become empty, and a retry of such a request fails as a reused
-- idempotency key.
CREATE FUNCTION erase_key(tenant_id bigint, erased text) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    event_id bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(tenant_id);
    IF NOT EXISTS (
        SELECT FROM edits WHERE tenant = tenant_id AND key = erased
    ) THEN
        RAISE EXCEPTION 'tenant % has no key %', tenant_id, erased;
    END IF;
    UPDATE events SET request_hash = ''
    WHERE tenant = tenant_id AND request_hash IS NOT NULL AND seq IN (
        SELECT seq FROM edits WHERE tenant = tenant_id AND key = erased
    );
    DELETE FROM embeddings WHERE tenant = tenant_id AND key = erased;
    DELETE FROM removals WHERE tenant = tenant_id AND key = erased;
    DELETE FROM changes WHERE tenant = tenant_id AND key = erased;
    DELETE FROM edits WHERE tenant = tenant_id AND key = erased;
    INSERT INTO events (tenant, seq, committed_at, source)
    SELECT tenant_id, max(seq) + 1,
           greatest(clock_timestamp(), max(committed_at)),
           'erased key ' || erased
    FROM events WHERE tenant = tenant_id
    RETURNING seq INTO event_id;
    RETURN event_id;
END
$$;

-- deletes a tenant with its history and API keys, leaving no record
CREATE FUNCTION erase_tenant(tenant_id bigint) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(tenant_id);
    DELETE FROM embeddings WHERE tenant = tenant_id;
    DELETE FROM removals WHERE tenant = tenant_id;
    DELETE FROM changes WHERE tenant = tenant_id;
    DELETE FROM edits WHERE tenant = tenant_id;
    DELETE FROM events WHERE tenant = tenant_id;
    DELETE FROM api_keys WHERE tenant = tenant_id;
    DELETE FROM tenants WHERE id = tenant_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no tenant %', tenant_id;
    END IF;
END
$$;

REVOKE EXECUTE ON FUNCTION erase_key, erase_tenant FROM PUBLIC;
