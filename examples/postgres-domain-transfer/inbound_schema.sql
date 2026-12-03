-- Install once as an administrator after setup.sql. PostgreSQL 17 does not
-- publish DDL through pgoutput. Keep a durable, per-domain schema epoch even
-- if a publication/shape change is undone while the consumer is disconnected.
-- ALTER PUBLICATION ... DROP TABLE can have no collected command object in
-- ddl_command_end. Compare the effective catalog profile on every publication
-- DDL, including membership removals. Other publications do not change it.
CREATE OR REPLACE FUNCTION delivery_bridge.supported_plan_publication() RETURNS oid
LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
    SELECT p.oid FROM pg_publication p
    WHERE p.pubname='flower_delivery_plan' AND NOT p.puballtables AND NOT p.pubviaroot
      AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
      AND NOT EXISTS (SELECT FROM pg_publication_namespace n WHERE n.pnpubid=p.oid)
      AND (SELECT count(*) FROM pg_publication_rel r WHERE r.prpubid=p.oid)=1
      AND EXISTS (SELECT FROM pg_publication_rel r WHERE r.prpubid=p.oid
                  AND r.prrelid=to_regclass('public.route_plan')
                  AND r.prqual IS NULL AND r.prattrs IS NULL)
$$;

CREATE TABLE IF NOT EXISTS delivery_bridge.plan_schema_epoch (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    epoch bigint NOT NULL DEFAULT 0,
    relation_oid oid NOT NULL,
    publication_oid oid NOT NULL,
    supported_oid oid
);
INSERT INTO delivery_bridge.plan_schema_epoch (relation_oid, publication_oid, supported_oid)
SELECT 'public.route_plan'::regclass, oid, delivery_bridge.supported_plan_publication()
FROM pg_publication WHERE pubname='flower_delivery_plan'
ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION delivery_bridge.note_plan_ddl() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE
    changed boolean;
    version bigint;
BEGIN
    -- COMMENT reports the planning relation/publication as its command object.
    -- Editing a description cannot change the contents of the logical stream.
    IF TG_TAG = 'COMMENT' THEN RETURN; END IF;
    IF TG_EVENT = 'sql_drop' THEN
        SELECT EXISTS (
            SELECT FROM pg_event_trigger_dropped_objects() d, delivery_bridge.plan_schema_epoch w
            WHERE (d.classid='pg_class'::regclass AND d.objid=w.relation_oid)
               OR (d.classid='pg_publication'::regclass AND d.objid=w.publication_oid)
        ) INTO changed;
    ELSE
        SELECT EXISTS (
            SELECT FROM pg_event_trigger_ddl_commands() d, delivery_bridge.plan_schema_epoch w
            WHERE (d.classid='pg_class'::regclass AND
                   (d.objid=w.relation_oid OR EXISTS
                       (SELECT FROM pg_inherits WHERE inhparent=w.relation_oid AND inhrelid=d.objid)))
               OR (d.classid='pg_publication'::regclass AND
                   (d.objid=w.publication_oid OR d.object_identity='flower_delivery_plan'))
        ) INTO changed;
    END IF;
    IF TG_TAG IN ('ALTER PUBLICATION','CREATE PUBLICATION','DROP PUBLICATION') THEN
        changed := changed OR (SELECT supported_oid IS DISTINCT FROM
                                     delivery_bridge.supported_plan_publication()
                               FROM delivery_bridge.plan_schema_epoch);
    END IF;
    IF changed THEN
        UPDATE delivery_bridge.plan_schema_epoch SET epoch=epoch+1,
            supported_oid=delivery_bridge.supported_plan_publication(),
            publication_oid=COALESCE((SELECT oid FROM pg_publication
                                      WHERE pubname='flower_delivery_plan'),publication_oid)
        RETURNING epoch INTO STRICT version;
        -- A connected reader stops at this commit before applying anything
        -- after the DDL. Offline readers compare the epoch before resuming.
        PERFORM pg_logical_emit_message(true,'flower.domain.ddl.v1',version::text);
    END IF;
END $$;
REVOKE ALL ON FUNCTION delivery_bridge.note_plan_ddl() FROM PUBLIC;

DO $$
DECLARE
    version bigint;
BEGIN
    IF NOT EXISTS (SELECT FROM pg_event_trigger WHERE evtname='flower_plan_ddl') THEN
        CREATE EVENT TRIGGER flower_plan_ddl ON ddl_command_end
            EXECUTE FUNCTION delivery_bridge.note_plan_ddl();
    END IF;
    IF NOT EXISTS (SELECT FROM pg_event_trigger WHERE evtname='flower_plan_drop') THEN
        CREATE EVENT TRIGGER flower_plan_drop ON sql_drop
            EXECUTE FUNCTION delivery_bridge.note_plan_ddl();
    END IF;
    -- Migration and subscriber sessions can run with session_replication_role
    -- set to replica. DDL there must fence exactly the same stream. A prior
    -- origin-only installation cannot attest to its intervening history.
    IF EXISTS (SELECT FROM pg_event_trigger WHERE evtname IN ('flower_plan_ddl','flower_plan_drop')
               AND evtenabled <> 'A') THEN
        ALTER EVENT TRIGGER flower_plan_ddl ENABLE ALWAYS;
        ALTER EVENT TRIGGER flower_plan_drop ENABLE ALWAYS;
        UPDATE delivery_bridge.plan_schema_epoch SET epoch=epoch+1
            RETURNING epoch INTO STRICT version;
        PERFORM pg_logical_emit_message(true,'flower.domain.ddl.v1',version::text);
    END IF;
END $$;
