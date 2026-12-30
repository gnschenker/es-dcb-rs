-- SQLite DCB event store schema (version 1).
-- Idempotent: CREATE IF NOT EXISTS / INSERT OR IGNORE.
-- Does not touch PRAGMA user_version (applications may use it).

CREATE TABLE IF NOT EXISTS dcb_schema_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dcb_counters (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    next_tx_id INTEGER NOT NULL,
    next_position INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    global_position INTEGER PRIMARY KEY,
    event_id        BLOB    NOT NULL UNIQUE,
    type            TEXT    NOT NULL CHECK (length(type) <= 255),
    data            TEXT    NOT NULL CHECK (json_valid(data)),
    metadata        TEXT    CHECK (metadata IS NULL OR json_valid(metadata)),
    occurred_at     TEXT    NOT NULL,
    tags            TEXT    NOT NULL CHECK (json_valid(tags)),
    tx_id           INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS event_tags (
    tag             TEXT    NOT NULL,
    global_position INTEGER NOT NULL,
    tx_id           INTEGER NOT NULL,
    PRIMARY KEY (tag, global_position),
    FOREIGN KEY (global_position) REFERENCES events(global_position)
);

CREATE INDEX IF NOT EXISTS idx_events_type_position
    ON events (type, global_position);

CREATE INDEX IF NOT EXISTS idx_events_tx_id_position
    ON events (tx_id, global_position);

CREATE INDEX IF NOT EXISTS idx_event_tags_tag_tx_pos
    ON event_tags (tag, tx_id, global_position);

INSERT OR IGNORE INTO dcb_schema_meta (id, version) VALUES (1, 1);
INSERT OR IGNORE INTO dcb_counters (id, next_tx_id, next_position) VALUES (1, 3, 1);
