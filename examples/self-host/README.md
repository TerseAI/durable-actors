# Self-host on one machine

Run an actor project and its state in Docker Compose. Copy these files into the project, next to its `package.json`, and create `.env` from `.env.example`. [Self-hosting on one machine](../../docs/self-hosting-one-machine.md) covers clients, settings, and upgrades.

## Configurations

| Setup | Actor state | Ownership and alarms | Start with |
| --- | --- | --- | --- |
| SQLite (default) | SQLite files on the `actor-data` volume | Files on the same volume | `docker compose up -d` |
| PostgreSQL | SQLite files on the `actor-data` volume | PostgreSQL | `docker compose -f compose.yaml -f compose.postgres.yaml up -d` |
| GCS | Objects in a GCS bucket | The bucket, or PostgreSQL when combined with it | `docker compose up -d` after uncommenting the GCS lines |

Actors always keep their state in SQLite. The storage setting decides where those databases are persisted.

### SQLite

The default needs only `DURABLE_ACTORS_SECRET`. Everything lives on the `actor-data` volume, so back it up: the machine is the only copy.

### PostgreSQL

`compose.postgres.yaml` adds a `postgres` service and sets `DURABLE_ACTORS_POSTGRES_URL`. Actor ownership and alarms then live in PostgreSQL, which you can back up and inspect with standard tools. Set `POSTGRES_PASSWORD` in `.env`. To use an existing database instead, drop the `postgres` service and set `DURABLE_ACTORS_POSTGRES_URL` to it; its user needs privileges to run migrations. Point one server at each database.

### GCS

Uncomment the GCS lines in `compose.yaml`, set `DURABLE_ACTORS_BUCKET` in `.env`, and save a service account key with read and write access to the bucket as `gcs-key.json`. On a Google Cloud VM, drop the key and its mount to use the VM's service account. Actor state then survives the machine. The volume still holds request history, the downloaded runtime, and alarms unless PostgreSQL is in use.

Combine it with PostgreSQL by starting with both files.
