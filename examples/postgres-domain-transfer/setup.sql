-- Run once as the database owner. The three roles are NOLOGIN group roles.
DO $$
BEGIN
    IF current_setting('server_version_num')::integer / 10000 <> 17
       OR current_setting('server_encoding') <> 'UTF8' THEN
        RAISE EXCEPTION 'This profile requires PostgreSQL 17 with UTF8 encoding';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='delivery_worker') THEN
        CREATE ROLE delivery_worker;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='delivery_client') THEN
        CREATE ROLE delivery_client;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='delivery_planner') THEN
        CREATE ROLE delivery_planner;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS public.route_plan (
    id text COLLATE "C" PRIMARY KEY CHECK (octet_length(id) BETWEEN 1 AND 100),
    route text CHECK (octet_length(route) <= 16384),
    stops bigint NOT NULL
);
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname='flower_delivery_plan') THEN
        CREATE PUBLICATION flower_delivery_plan FOR TABLE public.route_plan;
    END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS delivery_bridge;
CREATE SCHEMA IF NOT EXISTS delivery_exit;
CREATE TABLE IF NOT EXISTS delivery_bridge.control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    phase text NOT NULL CHECK (phase IN ('postgres','adopting','flower','exiting','verified','postgres_exit')),
    proof jsonb,
    slot_released boolean NOT NULL DEFAULT false,
    fenced_at timestamptz,
    opened_at timestamptz
);
INSERT INTO delivery_bridge.control (phase) VALUES ('postgres') ON CONFLICT DO NOTHING;

-- Effects and receipts outlive a worker lease and a route deletion.
CREATE TABLE IF NOT EXISTS delivery_bridge.receipts (
    command_id text COLLATE "C" PRIMARY KEY CHECK (octet_length(command_id) BETWEEN 1 AND 256),
    id text COLLATE "C" NOT NULL CHECK (octet_length(id) BETWEEN 1 AND 100),
    version integer NOT NULL CHECK (version > 0),
    UNIQUE (id, version)
);
CREATE TABLE IF NOT EXISTS delivery_bridge.effects (
    id text COLLATE "C" PRIMARY KEY,
    command_id text NOT NULL,
    version integer NOT NULL CHECK (version > 0)
);

CREATE TABLE IF NOT EXISTS delivery_exit.route_plan (LIKE public.route_plan INCLUDING ALL);
CREATE TABLE IF NOT EXISTS delivery_exit.receipts (LIKE delivery_bridge.receipts INCLUDING ALL);
CREATE TABLE IF NOT EXISTS delivery_exit.effects (LIKE delivery_bridge.effects INCLUDING ALL);

-- Both entry points serialize a command identity and the operation fence.
-- The primary and unique constraints independently enforce identity and sequence.
CREATE OR REPLACE FUNCTION delivery_bridge.mark(p_command text,p_id text)
RETURNS TABLE(command_id text,id text,version integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE
    mode text;
    result delivery_bridge.receipts;
    state_schema text;
BEGIN
    SELECT phase INTO STRICT mode FROM delivery_bridge.control WHERE singleton FOR SHARE;
    IF p_command IS NULL OR p_id IS NULL THEN RAISE EXCEPTION 'Missing command identity or delivery key'; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_command, 207));
    state_schema := CASE WHEN mode = 'postgres_exit' THEN 'delivery_exit' ELSE 'delivery_bridge' END;
    EXECUTE format('SELECT * FROM %I.receipts WHERE command_id=$1',state_schema)
        INTO result USING p_command;
    IF result.command_id IS NOT NULL THEN
        IF result.id <> p_id THEN RAISE EXCEPTION 'Command identity conflicts with the original delivery'; END IF;
        RETURN QUERY SELECT result.command_id,result.id,result.version;
        RETURN;
    END IF;
    IF mode NOT IN ('postgres','postgres_exit') THEN
        RAISE EXCEPTION 'Delivery writer is fenced in PostgreSQL (phase %); retry the same command identity',mode;
    END IF;
    IF mode = 'postgres' THEN
        PERFORM 1 FROM public.route_plan p WHERE p.id=p_id FOR KEY SHARE;
    ELSE
        PERFORM 1 FROM delivery_exit.route_plan p WHERE p.id=p_id FOR KEY SHARE;
    END IF;
    IF NOT FOUND THEN RAISE EXCEPTION 'Unknown delivery key'; END IF;

    EXECUTE format('INSERT INTO %I.effects AS e VALUES ($1,$2,1)
        ON CONFLICT (id) DO UPDATE SET command_id=EXCLUDED.command_id,version=e.version+1
        RETURNING command_id,id,version', state_schema) INTO result USING p_id,p_command;
    EXECUTE format('INSERT INTO %I.receipts VALUES ($1,$2,$3)',state_schema)
        USING result.command_id,result.id,result.version;
    RETURN QUERY SELECT result.command_id,result.id,result.version;
END $$;

CREATE OR REPLACE FUNCTION delivery_bridge.apply_event(p_command text,p_id text,p_version integer)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE
    mode text;
    previous delivery_bridge.receipts;
    latest integer;
BEGIN
    SELECT phase INTO STRICT mode FROM delivery_bridge.control WHERE singleton FOR SHARE;
    IF mode NOT IN ('adopting','flower','exiting') THEN
        RAISE EXCEPTION 'Recipient fenced (phase %)',mode;
    END IF;
    IF p_command IS NULL OR p_id IS NULL THEN RAISE EXCEPTION 'Missing command identity or delivery key'; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_command, 207));
    PERFORM pg_advisory_xact_lock(hashtextextended(p_id, 208));
    SELECT * INTO previous FROM delivery_bridge.receipts WHERE command_id=p_command;
    IF FOUND THEN
        IF (previous.id,previous.version) IS DISTINCT FROM (p_id,p_version) THEN
            RAISE EXCEPTION 'Event identity conflicts with the original receipt';
        END IF;
        RETURN 'duplicate';
    END IF;
    SELECT version INTO latest FROM delivery_bridge.effects WHERE id=p_id;
    IF p_version <= COALESCE(latest,0) THEN RAISE EXCEPTION 'Conflicting event at decided version'; END IF;
    IF p_version::bigint > COALESCE(latest,0)::bigint+1 THEN RETURN 'deferred'; END IF;
    INSERT INTO delivery_bridge.receipts VALUES (p_command,p_id,p_version);
    INSERT INTO delivery_bridge.effects VALUES (p_id,p_command,p_version)
        ON CONFLICT (id) DO UPDATE SET command_id=EXCLUDED.command_id,version=EXCLUDED.version;
    RETURN 'applied';
END $$;

-- Route planning stays at its original endpoint throughout the cutover. The
-- final transaction installs a fully reconciled independent PostgreSQL copy.
CREATE OR REPLACE FUNCTION delivery_bridge.mirror_plan() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE mode text;
BEGIN
    SELECT phase INTO STRICT mode FROM delivery_bridge.control WHERE singleton FOR SHARE;
    IF mode = 'postgres_exit' THEN
        IF TG_OP='TRUNCATE' THEN
            TRUNCATE delivery_exit.route_plan;
        ELSE
            IF TG_OP IN ('UPDATE','DELETE') THEN
                DELETE FROM delivery_exit.route_plan WHERE id=OLD.id;
            END IF;
            IF TG_OP IN ('UPDATE','INSERT') THEN
                INSERT INTO delivery_exit.route_plan VALUES (NEW.id,NEW.route,NEW.stops);
            END IF;
        END IF;
    END IF;
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER delivery_plan_mirror AFTER INSERT OR UPDATE OR DELETE
    ON public.route_plan FOR EACH ROW EXECUTE FUNCTION delivery_bridge.mirror_plan();
CREATE OR REPLACE TRIGGER delivery_plan_truncate AFTER TRUNCATE
    ON public.route_plan FOR EACH STATEMENT EXECUTE FUNCTION delivery_bridge.mirror_plan();

REVOKE ALL ON FUNCTION delivery_bridge.mark(text,text),
    delivery_bridge.apply_event(text,text,integer),delivery_bridge.mirror_plan() FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO delivery_planner;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON public.route_plan TO delivery_planner;
GRANT USAGE ON SCHEMA delivery_bridge TO delivery_client,delivery_worker;
GRANT EXECUTE ON FUNCTION delivery_bridge.mark(text,text) TO delivery_client;
GRANT EXECUTE ON FUNCTION delivery_bridge.apply_event(text,text,integer) TO delivery_worker;
GRANT USAGE ON SCHEMA delivery_exit TO delivery_client;
GRANT SELECT ON ALL TABLES IN SCHEMA delivery_exit TO delivery_client;
