ALTER TABLE durable_actors_alarm ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0;
