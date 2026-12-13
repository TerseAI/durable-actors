-- One row per Rapid log segment. `legacy_archive` marks segments whose epoch also holds archive
-- batches, markers or indexes, which hosts wrote before SQLite bases.
CREATE TABLE log_manifests (
    segment_id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    actor_name TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    owner_epoch BIGINT NOT NULL,
    manifest JSONB NOT NULL,
    legacy_archive BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX log_manifests_epoch ON log_manifests (project_id, actor_name, actor_id, owner_epoch);
