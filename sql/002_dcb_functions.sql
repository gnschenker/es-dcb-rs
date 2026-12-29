-- Canonical PostgreSQL DCB functions: single-round-trip load, stream, and atomic append.
--
-- Custom SQLSTATE codes raised by these functions:
--   DC001: Empty event batch
--   DC002: Concurrency conflict (DETAIL contains JSON {"actual_tx_id": ..., "actual_position": ...})
--   DC003: Inconsistent stream cursor (after_tx_id >= read_xmin)
--   DC004: Empty query (items array must be non-empty)
--   DC005: Invalid event tag or event type (must be non-empty strings)

CREATE OR REPLACE FUNCTION _dcb_build_where(p_items JSONB)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
    v_item       JSONB;
    v_types      TEXT[];
    v_tags       TEXT[];
    v_tag        TEXT;
    v_parts      TEXT[];
    v_item_preds TEXT[] := ARRAY[]::TEXT[];
BEGIN
    IF p_items IS NULL OR jsonb_typeof(p_items) <> 'array' OR jsonb_array_length(p_items) = 0 THEN
        RAISE EXCEPTION 'DCB query must contain at least one item'
            USING ERRCODE = 'DC004';
    END IF;

    FOR v_item IN SELECT value FROM jsonb_array_elements(p_items)
    LOOP
        v_parts := ARRAY[]::TEXT[];

        IF v_item ? 'types' AND jsonb_typeof(v_item->'types') = 'array' AND jsonb_array_length(v_item->'types') > 0 THEN
            SELECT ARRAY(SELECT jsonb_array_elements_text(v_item->'types')) INTO v_types;
            v_parts := array_append(v_parts, format('type = ANY(%L::text[])', v_types));
        END IF;

        IF v_item ? 'tags' AND jsonb_typeof(v_item->'tags') = 'array' AND jsonb_array_length(v_item->'tags') > 0 THEN
            SELECT ARRAY(SELECT jsonb_array_elements_text(v_item->'tags')) INTO v_tags;
            FOREACH v_tag IN ARRAY v_tags LOOP
                IF v_tag IS NULL OR length(v_tag) = 0 THEN
                    RAISE EXCEPTION 'DCB query tag must be a non-empty string'
                        USING ERRCODE = 'DC005';
                END IF;
            END LOOP;
            v_parts := array_append(v_parts, format('tags @> %L::text[]', v_tags));
        END IF;

        IF cardinality(v_parts) = 0 THEN
            v_item_preds := array_append(v_item_preds, 'TRUE');
        ELSIF cardinality(v_parts) = 1 THEN
            v_item_preds := array_append(v_item_preds, v_parts[1]);
        ELSE
            v_item_preds := array_append(v_item_preds, '(' || array_to_string(v_parts, ' AND ') || ')');
        END IF;
    END LOOP;

    IF cardinality(v_item_preds) = 1 THEN
        RETURN v_item_preds[1];
    ELSE
        RETURN '(' || array_to_string(v_item_preds, ' OR ') || ')';
    END IF;
END;
$$;

-- Single-round-trip committed-only load.
-- Always returns at least one row when 0 events match (with global_position IS NULL) so the
-- caller receives the exact snapshot read_xmin captured under the same MVCC snapshot.
CREATE OR REPLACE FUNCTION dcb_load(p_items JSONB)
RETURNS TABLE (
    global_position BIGINT,
    event_id        UUID,
    type            VARCHAR(255),
    data            JSONB,
    metadata        JSONB,
    occurred_at     TIMESTAMPTZ,
    tags            TEXT[],
    tx_id           TEXT,
    read_xmin       TEXT
)
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
    v_where TEXT;
    v_xmin  xid8;
    v_sql   TEXT;
BEGIN
    v_where := _dcb_build_where(p_items);
    -- Because dcb_load is STABLE, all queries inside it execute under the caller's single MVCC snapshot.
    v_xmin := pg_snapshot_xmin(pg_current_snapshot());
    v_sql := format($q$
        SELECT
            ev.global_position,
            ev.event_id,
            ev.type,
            ev.data,
            ev.metadata,
            ev.occurred_at,
            ev.tags,
            ev.tx_id::text AS tx_id,
            $1::text AS read_xmin
        FROM events ev
        WHERE (%s)
          AND ev.tx_id < $1
        ORDER BY ev.tx_id ASC, ev.global_position ASC
    $q$, v_where);

    RETURN QUERY EXECUTE v_sql USING v_xmin;

    IF NOT FOUND THEN
        RETURN QUERY SELECT
            NULL::BIGINT,
            NULL::UUID,
            NULL::VARCHAR(255),
            NULL::JSONB,
            NULL::JSONB,
            NULL::TIMESTAMPTZ,
            NULL::TEXT[],
            NULL::TEXT,
            v_xmin::TEXT;
    END IF;
END;
$$;

-- Keyset-paginated committed-only stream on (tx_id, global_position).
CREATE OR REPLACE FUNCTION dcb_stream(
    p_items       JSONB,
    p_after_tx_id TEXT DEFAULT '0',
    p_after_pos   BIGINT DEFAULT 0,
    p_batch_size  INT DEFAULT 100
)
RETURNS TABLE (
    global_position BIGINT,
    event_id        UUID,
    type            VARCHAR(255),
    data            JSONB,
    metadata        JSONB,
    occurred_at     TIMESTAMPTZ,
    tags            TEXT[],
    tx_id           TEXT
)
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
    v_where TEXT;
    v_sql   TEXT;
BEGIN
    v_where := _dcb_build_where(p_items);
    v_sql := format($q$
        SELECT
            ev.global_position,
            ev.event_id,
            ev.type,
            ev.data,
            ev.metadata,
            ev.occurred_at,
            ev.tags,
            ev.tx_id::text AS tx_id
        FROM events ev
        WHERE (%s)
          AND ev.tx_id < pg_snapshot_xmin(pg_current_snapshot())
          AND (ev.tx_id, ev.global_position) > ($1::xid8, $2)
        ORDER BY ev.tx_id ASC, ev.global_position ASC
        LIMIT $3
    $q$, v_where);

    RETURN QUERY EXECUTE v_sql USING p_after_tx_id, p_after_pos, p_batch_size;
END;
$$;

-- Single-round-trip atomic DCB append.
-- Works both standalone (auto-committed in 1 round-trip) and inside a caller's transaction
-- (append_in_tx), enabling atomic side-table writes (personal-data vaults, outboxes, etc.).
CREATE OR REPLACE FUNCTION dcb_append(
    p_events            JSONB,
    p_condition         JSONB DEFAULT NULL,
    p_lock_timeout      TEXT DEFAULT '5s',
    p_statement_timeout TEXT DEFAULT '30s'
)
RETURNS TABLE (
    global_position BIGINT,
    event_id        UUID,
    type            VARCHAR(255),
    data            JSONB,
    metadata        JSONB,
    occurred_at     TIMESTAMPTZ,
    tags            TEXT[],
    tx_id           TEXT
)
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_ev          JSONB;
    v_tag         TEXT;
    v_items       JSONB;
    v_where       TEXT;
    v_after_tx_id TEXT;
    v_after_pos   BIGINT;
    v_read_xmin   TEXT;
    v_lock        RECORD;
    v_violated    BOOLEAN;
    v_tail_tx     TEXT;
    v_tail_pos    BIGINT;
    v_exists_sql  TEXT;
    v_tail_sql    TEXT;
BEGIN
    IF p_events IS NULL OR jsonb_typeof(p_events) <> 'array' OR jsonb_array_length(p_events) = 0 THEN
        RAISE EXCEPTION 'Cannot append an empty event batch'
            USING ERRCODE = 'DC001';
    END IF;

    -- Validate all events up front before acquiring any advisory locks.
    FOR v_ev IN SELECT value FROM jsonb_array_elements(p_events)
    LOOP
        IF NOT (v_ev ? 'type') OR length(COALESCE(v_ev->>'type', '')) = 0 THEN
            RAISE EXCEPTION 'Event type must be a non-empty string'
                USING ERRCODE = 'DC005';
        END IF;
        IF NOT (v_ev ? 'data') OR v_ev->'data' IS NULL OR jsonb_typeof(v_ev->'data') = 'null' THEN
            RAISE EXCEPTION 'Event data must not be null'
                USING ERRCODE = 'DC005';
        END IF;
        IF v_ev ? 'tags' AND jsonb_typeof(v_ev->'tags') = 'array' THEN
            FOR v_tag IN SELECT jsonb_array_elements_text(v_ev->'tags')
            LOOP
                IF v_tag IS NULL OR length(v_tag) = 0 THEN
                    RAISE EXCEPTION 'Event tag must be a non-empty string'
                        USING ERRCODE = 'DC005';
                END IF;
            END LOOP;
        END IF;
    END LOOP;

    IF p_condition IS NOT NULL THEN
        v_items       := p_condition->'items';
        v_after_tx_id := p_condition->>'after_tx_id';
        v_after_pos   := (p_condition->>'after_pos')::BIGINT;
        v_read_xmin   := p_condition->>'read_xmin';

        -- Validate query items & cursor consistency before locking.
        v_where := _dcb_build_where(v_items);

        IF v_read_xmin IS NOT NULL AND v_after_tx_id IS NOT NULL THEN
            IF NOT (v_after_tx_id::xid8 < v_read_xmin::xid8) THEN
                RAISE EXCEPTION 'Inconsistent stream cursor: tx_id % is not less than read_xmin %',
                    v_after_tx_id, v_read_xmin
                    USING ERRCODE = 'DC003';
            END IF;
        END IF;

        IF p_lock_timeout IS NOT NULL THEN
            PERFORM set_config('lock_timeout', p_lock_timeout, TRUE);
        END IF;
        IF p_statement_timeout IS NOT NULL THEN
            PERFORM set_config('statement_timeout', p_statement_timeout, TRUE);
        END IF;

        -- Compute union of condition + event lock keys, deduplicated (exclusive wins over shared),
        -- sorted in locale-independent C byte order to prevent deadlocks, hashed with 64-bit hashtextextended.
        FOR v_lock IN
            WITH cond_locks AS (
                -- Item with tags -> exclusive tag:<t> (types ignored)
                SELECT 'tag:' || t AS lock_key, TRUE AS is_exclusive
                FROM jsonb_array_elements(v_items) AS item,
                     LATERAL jsonb_array_elements_text(COALESCE(item->'tags', '[]'::jsonb)) AS t
                WHERE jsonb_typeof(COALESCE(item->'tags', '[]'::jsonb)) = 'array'
                  AND jsonb_array_length(COALESCE(item->'tags', '[]'::jsonb)) > 0

                UNION ALL

                -- Item without tags but with types -> exclusive type:<T>
                SELECT 'type:' || ty AS lock_key, TRUE AS is_exclusive
                FROM jsonb_array_elements(v_items) AS item,
                     LATERAL jsonb_array_elements_text(COALESCE(item->'types', '[]'::jsonb)) AS ty
                WHERE COALESCE(jsonb_array_length(COALESCE(item->'tags', '[]'::jsonb)), 0) = 0
                  AND jsonb_typeof(COALESCE(item->'types', '[]'::jsonb)) = 'array'
                  AND jsonb_array_length(COALESCE(item->'types', '[]'::jsonb)) > 0

                UNION ALL

                -- Match-all item -> exclusive all
                SELECT 'all' AS lock_key, TRUE AS is_exclusive
                FROM jsonb_array_elements(v_items) AS item
                WHERE COALESCE(jsonb_array_length(COALESCE(item->'tags', '[]'::jsonb)), 0) = 0
                  AND COALESCE(jsonb_array_length(COALESCE(item->'types', '[]'::jsonb)), 0) = 0
            ),
            event_locks AS (
                -- Event tags -> exclusive tag:<t>
                SELECT 'tag:' || t AS lock_key, TRUE AS is_exclusive
                FROM jsonb_array_elements(p_events) AS ev,
                     LATERAL jsonb_array_elements_text(COALESCE(ev->'tags', '[]'::jsonb)) AS t

                UNION ALL

                -- Event type -> exclusive type:<T>
                SELECT 'type:' || (ev->>'type') AS lock_key, TRUE AS is_exclusive
                FROM jsonb_array_elements(p_events) AS ev

                UNION ALL

                -- Event-originated 'all' -> shared (only conflicts with match-all condition)
                SELECT 'all' AS lock_key, FALSE AS is_exclusive
            ),
            merged AS (
                SELECT lock_key, bool_or(is_exclusive) AS is_exclusive
                FROM (
                    SELECT * FROM cond_locks
                    UNION ALL
                    SELECT * FROM event_locks
                ) raw_locks
                GROUP BY lock_key
            )
            SELECT lock_key, is_exclusive
            FROM merged
            ORDER BY lock_key COLLATE "C" ASC
        LOOP
            IF v_lock.is_exclusive THEN
                PERFORM pg_advisory_xact_lock(hashtextextended(v_lock.lock_key, 0));
            ELSE
                PERFORM pg_advisory_xact_lock_shared(hashtextextended(v_lock.lock_key, 0));
            END IF;
        END LOOP;

        -- Run failIfEventsMatch existence check under the held advisory locks.
        IF v_after_tx_id IS NOT NULL THEN
            IF v_read_xmin IS NOT NULL THEN
                v_exists_sql := format($q$
                    SELECT EXISTS (
                        SELECT 1
                        FROM events
                        WHERE (%s)
                          AND (
                              (tx_id, global_position) > ($1::xid8, $2)
                              OR ($2 > 0 AND global_position < $2 AND tx_id >= $3::xid8)
                          )
                        LIMIT 1
                    )
                $q$, v_where);
                EXECUTE v_exists_sql INTO v_violated USING v_after_tx_id, COALESCE(v_after_pos, 0), v_read_xmin;
            ELSE
                v_exists_sql := format($q$
                    SELECT EXISTS (
                        SELECT 1
                        FROM events
                        WHERE (%s)
                          AND (tx_id, global_position) > ($1::xid8, $2)
                        LIMIT 1
                    )
                $q$, v_where);
                EXECUTE v_exists_sql INTO v_violated USING v_after_tx_id, COALESCE(v_after_pos, 0);
            END IF;
        ELSE
            v_exists_sql := format($q$
                SELECT EXISTS (
                    SELECT 1
                    FROM events
                    WHERE (%s)
                    LIMIT 1
                )
            $q$, v_where);
            EXECUTE v_exists_sql INTO v_violated;
        END IF;

        IF v_violated THEN
            v_tail_sql := format($q$
                SELECT tx_id::text, global_position
                FROM events
                WHERE (%s)
                ORDER BY tx_id DESC, global_position DESC
                LIMIT 1
            $q$, v_where);
            EXECUTE v_tail_sql INTO v_tail_tx, v_tail_pos;

            RAISE EXCEPTION 'Append condition failed: matching events exist after specified position'
                USING ERRCODE = 'DC002',
                      DETAIL = jsonb_build_object(
                          'actual_tx_id', COALESCE(v_tail_tx, '0'),
                          'actual_position', COALESCE(v_tail_pos, 0)
                      )::text;
        END IF;
    END IF;

    -- Single batch INSERT preserving input array order and deduplicating tags per event.
    RETURN QUERY
    INSERT INTO events (type, data, metadata, tags)
    SELECT
        (e.ev->>'type')::VARCHAR(255),
        e.ev->'data',
        CASE
            WHEN e.ev ? 'metadata' AND jsonb_typeof(e.ev->'metadata') <> 'null' THEN e.ev->'metadata'
            ELSE NULL
        END,
        COALESCE(
            ARRAY(
                SELECT d.t
                FROM (
                    SELECT DISTINCT t
                    FROM jsonb_array_elements_text(COALESCE(e.ev->'tags', '[]'::jsonb)) AS t
                ) d
                ORDER BY d.t COLLATE "C"
            ),
            ARRAY[]::TEXT[]
        )
    FROM jsonb_array_elements(p_events) WITH ORDINALITY AS e(ev, ord)
    ORDER BY e.ord ASC
    RETURNING
        events.global_position,
        events.event_id,
        events.type,
        events.data,
        events.metadata,
        events.occurred_at,
        events.tags,
        events.tx_id::text;
END;
$$;
