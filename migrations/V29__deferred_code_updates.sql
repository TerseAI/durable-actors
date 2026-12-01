-- When a host on replaced code retires if it has not stopped on its own.
ALTER TABLE durable_actors_spares ADD COLUMN retire_at TIMESTAMPTZ;
