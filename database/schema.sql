-- Remote owns initialization. Applications only open this prepared database.
CREATE TABLE IF NOT EXISTS machine_stats (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cpu_percent REAL NOT NULL,
    ram_used_mb REAL NOT NULL,
    ram_total_mb REAL NOT NULL,
    disk_used_gb REAL NOT NULL,
    disk_total_gb REAL NOT NULL,
    collected_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS error_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    app_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    level TEXT NOT NULL CHECK(level IN ('INFO', 'WARN', 'ERROR', 'CRITICAL', 'PANIC')),
    message TEXT NOT NULL,
    stack_trace TEXT,
    metadata TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS delivery_status (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    record_type TEXT NOT NULL CHECK(record_type IN ('machine_stat', 'error_log')),
    record_id INTEGER NOT NULL,
    queued_at TEXT NOT NULL,
    sent_at TEXT,
    -- NULL means normal delivery; a reason quarantines the existing payload.
    quarantine_reason TEXT CHECK (
        quarantine_reason IS NULL OR
        (sent_at IS NULL AND length(quarantine_reason) BETWEEN 1 AND 512)
    ),
    attempt_count INTEGER NOT NULL DEFAULT 0,
    last_attempt_at TEXT,
    UNIQUE(record_type, record_id)
);

CREATE INDEX IF NOT EXISTS idx_delivery_status_pending
    ON delivery_status(record_type, queued_at, id)
    WHERE sent_at IS NULL AND quarantine_reason IS NULL;

CREATE INDEX IF NOT EXISTS idx_delivery_status_sent
    ON delivery_status(sent_at, id) WHERE sent_at IS NOT NULL;

-- Buffer limit (ADR-0009): picks the oldest pending log of one level.
CREATE INDEX IF NOT EXISTS idx_error_logs_level ON error_logs(level, id);

-- Quarantined entries are rare; the hard-limit phase reads them oldest first.
CREATE INDEX IF NOT EXISTS idx_delivery_status_quarantined
    ON delivery_status(id) WHERE quarantine_reason IS NOT NULL;

-- Records dropped by the buffer limit, per log level or 'machine_stat'. Updated in
-- the same transaction as the deletion; counters only grow (reported to central, ADR-0010).
CREATE TABLE IF NOT EXISTS buffer_drops (
    kind TEXT PRIMARY KEY CHECK(kind IN ('INFO', 'WARN', 'ERROR', 'CRITICAL', 'PANIC', 'machine_stat')),
    dropped INTEGER NOT NULL CHECK(dropped >= 0),
    last_dropped_at TEXT NOT NULL
);

-- Application instances registered by the SDKs through the agent API (ADR-0024,
-- ADR-0026). Register inserts the row; Renew moves last_beat_at; appwatch ends a
-- running instance as 'crashed' (the runtime wrote its crash output file) or
-- 'lost' (process gone, or no renewal for 3 leases); Close sets 'stopped'.
-- process_start_ticks and pid_namespace come from the client's /proc on Linux and
-- let remote check the PID only within the same PID namespace (NULL elsewhere).
-- last_sequence is the last log sequence accepted from the instance: a resent log
-- whose sequence is not greater is a duplicate (exactly-once delivery).
CREATE TABLE IF NOT EXISTS app_instances (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    app_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    pid INTEGER NOT NULL CHECK(pid > 0),
    process_start_ticks INTEGER,
    pid_namespace TEXT,
    sdk_name TEXT NOT NULL,
    sdk_version TEXT NOT NULL,
    lease_seconds INTEGER NOT NULL CHECK(lease_seconds BETWEEN 1 AND 300),
    started_at TEXT NOT NULL,
    last_beat_at TEXT NOT NULL,
    last_sequence INTEGER NOT NULL DEFAULT 0 CHECK(last_sequence >= 0),
    state TEXT NOT NULL DEFAULT 'running' CHECK(state IN ('running', 'stopped', 'crashed', 'lost')),
    ended_at TEXT,
    CHECK((state = 'running') = (ended_at IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_app_instances_running
    ON app_instances(id) WHERE state = 'running';

CREATE INDEX IF NOT EXISTS idx_app_instances_ended
    ON app_instances(ended_at, id) WHERE state <> 'running';
