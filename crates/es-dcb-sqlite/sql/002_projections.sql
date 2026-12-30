-- Projection checkpoints. Separate from the events schema version.
-- No LISTEN/NOTIFY: in-process Notify after standalone append, polling otherwise.

CREATE TABLE IF NOT EXISTS projection_checkpoints (
    name          TEXT PRIMARY KEY,
    last_tx_id    INTEGER NULL,
    last_position INTEGER NULL,
    updated_at    TEXT NOT NULL DEFAULT (datetime('now'))
);
