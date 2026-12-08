-- One row per project: its secrets as AES-256-GCM ciphertext bound to the project ID.
CREATE TABLE durable_actors_project_secrets (
    project_id TEXT PRIMARY KEY,
    sealed BYTEA NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
