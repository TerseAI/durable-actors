-- The history sweep finds an actor's manifests by its archive name prefix and ages them like
-- archive objects. Rows written before this migration have no prefix and are never swept.
ALTER TABLE log_manifests
    ADD COLUMN archive_actor TEXT,
    ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT now();

CREATE INDEX log_manifests_archive_actor ON log_manifests (archive_actor);
