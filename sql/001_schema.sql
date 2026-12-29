-- Canonical DCB Event Store schema (100% compatible with es-dcb-library).
-- Safe for zero-downtime rolling deploys: guards table, indexes, and reloptions with
-- catalog checks so subsequent startups acquire ZERO table locks on `events`.

DO $$
BEGIN
    IF to_regclass('events') IS NULL THEN
        CREATE TABLE events (
            global_position BIGSERIAL    PRIMARY KEY,
            event_id        UUID         NOT NULL DEFAULT gen_random_uuid() UNIQUE,
            type            VARCHAR(255) NOT NULL,
            data            JSONB        NOT NULL,
            metadata        JSONB,
            occurred_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
            tags            TEXT[]       NOT NULL,
            tx_id           xid8         NOT NULL DEFAULT pg_current_xact_id()
        );
    END IF;

    IF to_regclass('idx_events_tags_gin') IS NULL THEN
        CREATE INDEX idx_events_tags_gin
            ON events USING GIN (tags array_ops)
            WITH (gin_pending_list_limit = 65536);
    END IF;

    IF to_regclass('idx_events_type_position') IS NULL THEN
        CREATE INDEX idx_events_type_position
            ON events (type, global_position);
    END IF;

    IF to_regclass('idx_events_tx_id_position') IS NULL THEN
        CREATE INDEX idx_events_tx_id_position
            ON events (tx_id, global_position);
    END IF;

    IF to_regclass('idx_events_occurred_at_brin') IS NULL THEN
        CREATE INDEX idx_events_occurred_at_brin
            ON events USING BRIN (occurred_at)
            WITH (pages_per_range = 128);
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname = 'events'
          AND n.nspname = current_schema()
          AND c.reloptions IS NOT NULL
          AND 'autovacuum_vacuum_scale_factor=0.01' = ANY(c.reloptions)
    ) THEN
        ALTER TABLE events SET (
            autovacuum_vacuum_scale_factor  = 0.01,
            autovacuum_analyze_scale_factor = 0.005,
            autovacuum_vacuum_cost_delay    = 2
        );
    END IF;
END;
$$;
