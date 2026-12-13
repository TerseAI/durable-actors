# Self-host Durable Actors on one machine

Run your actors and their state in one container with Docker Compose. This suits an open-source app that ships its actors, a staging box, or a small deployment. State is SQLite on a Docker volume, so the machine is the only copy until you back it up.

The container runs the same local runtime as `durable-actors dev`, without code reloading. Actor code runs as ordinary processes inside the container, with no sandbox between actors, so run only code you trust. For isolated actors, several machines, and object storage, [self-host on GCP](self-hosting.md).

## Add the files to your actor project

Copy [`Dockerfile`](../examples/self-host/Dockerfile), [`compose.yaml`](../examples/self-host/compose.yaml), and [`.dockerignore`](../examples/self-host/.dockerignore) from `examples/self-host` into the actor project, next to its `package.json`. Then create `.env` with a long random secret:

```sh
echo "DURABLE_ACTORS_SECRET=$(openssl rand -hex 32)" > .env
docker compose up -d
```

The first start downloads the runtime that matches the project's `durable-actors` version into the volume. The server is ready when `docker compose logs actors` prints `Ready`.

## Connect your backend

Give your backend the same secret and project:

```sh
DURABLE_ACTORS_CONTROL_PLANE_URL=http://localhost:7100
DURABLE_ACTORS_PROJECT_ID=default
DURABLE_ACTORS_SECRET=<the secret from .env>
```

A backend in the same Compose file reaches the server at `http://actors:7100` instead. Generate its client with `durable-actors generate` while the server runs.

Browsers open WebSockets at `DURABLE_ACTORS_PUBLIC_URL`. It defaults to `http://localhost:7100`. When users reach the machine by name, set it in `.env` to that origin and put an HTTPS proxy that forwards WebSockets in front of port 7100.

The [example's README](../examples/self-host/README.md) shows two other setups: PostgreSQL for actor ownership and alarms, and a GCS bucket for actor state.

## Settings

| Variable | Default in `compose.yaml` | Description |
| --- | --- | --- |
| `DURABLE_ACTORS_SECRET` | Required | Shared secret for your backend. The server refuses to listen beyond loopback without one, and its observe routes, which read actor data, require it. |
| `DURABLE_ACTORS_PUBLIC_URL` | `http://localhost:7100` | Origin browsers use for WebSockets and sessions. |
| `DURABLE_ACTORS_PROJECT_ID` | `default` | Actor project ID your backend uses. |
| `DURABLE_ACTORS_LISTEN_ADDRESS` | `0.0.0.0` | Listening address inside the container. |
| `DURABLE_ACTORS_DATA_DIR` | `/data/state` | Actor state on the `actor-data` volume. |
| `DURABLE_ACTORS_CACHE_DIR` | `/data/runtime` | Downloaded runtime on the same volume. |

[Configuration](reference/configuration.md) lists the rest, such as `DURABLE_ACTORS_HOST_IDLE_TIMEOUT_MS`.

## Deploy, back up, and upgrade

- Deploy new actor code with `docker compose up -d --build`. Actors keep their state.
- Back up the `actor-data` volume while the service is stopped, for example with `docker compose stop` and a copy of the volume.
- Upgrade by changing the `durable-actors` version in `package.json`, running `bun install`, and rebuilding.
