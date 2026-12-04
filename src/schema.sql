CREATE TABLE records (
    sequence INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    id TEXT NOT NULL,
    scope TEXT,
    data TEXT NOT NULL CHECK (json_valid(data)),
    UNIQUE (kind, id)
);
CREATE INDEX records_scope ON records (kind, scope, sequence);
CREATE INDEX checks_schedule ON records (json_extract(data, '$.next_poll'))
    WHERE kind = 'check' AND json_extract(data, '$.active') = 1;

CREATE TABLE messages (
    sequence INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    recipient TEXT NOT NULL,
    acknowledged_at INTEGER,
    data TEXT NOT NULL CHECK (json_valid(data))
);
CREATE INDEX messages_recipient ON messages (recipient, sequence);
CREATE INDEX messages_pending ON messages (recipient, sequence) WHERE acknowledged_at IS NULL;

CREATE TABLE events (
    sequence INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    objective TEXT,
    data TEXT NOT NULL CHECK (json_valid(data))
);
CREATE INDEX events_objective ON events (objective, sequence);
