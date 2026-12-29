-- Projection checkpoints and FOR EACH STATEMENT notification trigger (compatible with es-dcb-library).
-- Safe for zero-downtime rolling deploys: guards table, function, and trigger with catalog
-- checks so subsequent startups acquire ZERO table locks on `events`.

DO $$
BEGIN
    IF to_regclass('projection_checkpoints') IS NULL THEN
        CREATE TABLE projection_checkpoints (
            name          TEXT        PRIMARY KEY,
            last_tx_id    xid8        NULL,
            last_position BIGINT      NULL,
            updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION es_notify_event_inserted()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM pg_notify('es_events', '');
    RETURN NULL;
END;
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_trigger t
        JOIN pg_class c ON c.oid = t.tgrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE t.tgname = 'trg_es_events_notify'
          AND c.relname = 'events'
          AND n.nspname = current_schema()
          AND NOT t.tgisinternal
    ) THEN
        CREATE TRIGGER trg_es_events_notify
            AFTER INSERT ON events
            FOR EACH STATEMENT
            EXECUTE FUNCTION es_notify_event_inserted();
    END IF;
END;
$$;
