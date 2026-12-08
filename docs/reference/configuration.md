# Environment variables

Configuration uses environment variables. Precedence is to use exported variables followed by reading a .env in the folder durable-actors executes in. There is also support for specifying an env file using the `--env-file` switch.

## Connecting to the control plane

| Variable                           | Default                                 | Description                                                                                                                 |
| ---------------------------------- | --------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `DURABLE_ACTORS_PROJECT_ID`        | `local` on localhost; required remotely | Actor project ID; use the same value in the server registration and backend.                                                |
| `DURABLE_ACTORS_CONTROL_PLANE_URL` | `http://127.0.0.1:7100`                 | HTTP(S) server origin. Paths, query strings, fragments, and embedded credentials are not allowed.                           |
| `DURABLE_ACTORS_SECRET`            | Unset                                   | Optional shared secret. Set the same value on the server and backend to enable authentication. Keep it out of browser code. |
| `DURABLE_ACTORS_INVOKE_API_KEY`    | Unset                                   | Optional long-lived key for backends that only call actors. Accepted solely by `invoke`, `find-actor`, and `find-websocket`; it cannot deploy, issue sessions, read contracts, observe, or publish socket effects. Invocations are limited to published RPC methods like a session; WebSocket URLs carry the metadata the backend supplies, as with the secret. The server requires `DURABLE_ACTORS_SECRET` alongside it, and the two must differ. On a backend, set it instead of `DURABLE_ACTORS_SECRET`; the SDKs send it when no secret is set. |

## Diagnostics and runtime overrides

| Variable                   | Default                   | Description                                                                                      |
| -------------------------- | ------------------------- | ------------------------------------------------------------------------------------------------ |
| `RUST_LOG`                 | `info`                    | Runtime log filter, such as `warn` or `debug`; the packaged container supplies its own filter.   |
| `DURABLE_ACTORS_TELEMETRY` | Disabled                  | Set to `1` to enable SDK invocation telemetry on standard error; unset or `0` keeps it disabled. |
| `DURABLE_ACTORS_BINARY`    | Downloaded runtime        | Use an existing native executable. Relative paths resolve from the working directory.            |
| `DURABLE_ACTORS_CACHE_DIR` | `~/.cache/durable-actors` | Runtime download cache; ignored when `DURABLE_ACTORS_BINARY` is set.                             |

## Local development

| Variable                    | Default                            | Description                                                                                                           |
| --------------------------- | ---------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `DURABLE_ACTORS_PROJECT`    | `.`                                | Actor project directory.                                                                                              |
| `DURABLE_ACTORS_ENTRYPOINT` | Auto-detected | Actor source file, relative to the project. Discovers `actors.ts` or `actors.py` in `src/` or the project root; multiple matches require an explicit setting. |
| `DURABLE_ACTORS_PORT`       | `7100`                             | Listening port; `0` selects a free port. `--port` overrides it for one run.                                           |
| `DURABLE_ACTORS_DATA_DIR`   | `<project>/.durable-actors`        | Persistent local state directory.                                                                                     |
| `DURABLE_ACTORS_LISTEN_ADDRESS` | `127.0.0.1` | Listening IP address. Any address beyond loopback, such as `0.0.0.0` in a container, requires `DURABLE_ACTORS_SECRET`. |
| `DURABLE_ACTORS_PUBLIC_URL` | The listening origin | Origin clients reach the server at, used in WebSocket and export URLs. |
| `DURABLE_ACTORS_STORAGE`    | `local`                            | `local` for file storage or `gcs` for a GCS bucket. GCS also requires `DURABLE_ACTORS_BUCKET` and Google credentials. |
| `DURABLE_ACTORS_POSTGRES_URL` | Unset | PostgreSQL URL for actor ownership and alarms, which otherwise live in the storage and a local file. The user needs migration privileges. Point one server at each database. |
| `DURABLE_ACTORS_LOCAL_HOST_BINARY` | The runtime | Executable run for each actor host; it must not exit before the host does. |
| `DURABLE_ACTORS_LOCAL_HOST_READY_TIMEOUT_MS` | `30000` | Time a new actor host has to become ready. |
| `DURABLE_ACTORS_LOCAL_HOST_LEASE_MS` | Unset | Actor host lease, which may exceed 60000 ms for debugging. Leases of exited hosts are then released. |

## WebSockets

| Variable                                | Default | Description                                                                                                                          |
| --------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `DURABLE_ACTORS_SOCKET_MAX_CONNECTIONS` | `32768` | Per-actor connection limit on each process; 1–32,768, including pending connect handlers. Actual capacity depends on workload and gateway resources. |

### Socket edges

A process with `DURABLE_ACTORS_PROCESS_ROLE=socket_edge` serves `/v1/socket` and `/healthz` and nothing else. It holds each browser connection with its ID, tags and the actor's automatic response, and sends every socket event to `POST /internal/socket-events` on the control plane, which runs it on the actor's host as a gateway would. The edge reads no database or bucket, so control-plane releases leave its sockets open; it restarts only when its own image or settings change. Its contracts with the control plane are the socket ticket, the socket-events request, and the Redis socket bus messages. Run control planes with `DURABLE_ACTORS_GATEWAY_ACCEPT_CONNECTIONS=false` and route `/v1/socket` to the edges.

| Variable | Description |
| --- | --- |
| `DURABLE_ACTORS_CONTROL_PLANE_URL` | Required. Control-plane Service origin that receives socket events. |
| `DURABLE_ACTORS_REDIS_URL` | Required. The same Redis as the control plane, which publishes the actor's socket effects there. `DURABLE_ACTORS_REDIS_CA_CERT` applies as for the control plane. |
| `DURABLE_ACTORS_JWT_SIGNING_KEY` | Required. The control plane's signing key, used only to verify socket tickets. `DURABLE_ACTORS_JWT_KEY_ID`, `DURABLE_ACTORS_JWT_ISSUER` and `DURABLE_ACTORS_AUTHORITY_JWT_AUDIENCE` must match the control plane. |
| `DURABLE_ACTORS_SECRET` | The control plane's admin key, sent with each socket event. |
| `DURABLE_ACTORS_CONTROL_PLANE_BIND` | Listen address, `127.0.0.1:7100` by default. |

`DURABLE_ACTORS_SOCKET_MAX_CONNECTIONS` and the `DURABLE_ACTORS_PLATFORM_TELEMETRY_*` variables apply as for the control plane. A socket event that no control plane accepts is retried for 30 seconds; one whose outcome is unknown is not replayed.

## Capacity and placement

| Variable                                | Default | Description                                                                                                                                                                                                                                                                                 |
| --------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DURABLE_ACTORS_HOST_IDLE_TIMEOUT_MS`   | `10000` | Actor idle time before eviction; 1–86400000 ms. Applies locally too. Method calls and WebSocket handlers reset the timer; running handlers defer eviction. Open WebSockets remain at the gateway and do not keep the sandbox alive. Automatic gateway replies do not reset actor idle time. |
| `DURABLE_ACTORS_HOST_STARTUP_MS`        | `30000` | How long the executor may take to load the actor's code, in milliseconds.                                                                                                                                                                                                                   |
| `DURABLE_ACTORS_SPARE_IDLE` | `64` | Ready actor sandboxes of the default actor size per image and configured compute region; must not exceed the fleet budget. Zero creates hosts on demand. Control-plane replicas must share pool settings. Customer secrets are installed at assignment. |
| `DURABLE_ACTORS_SPARE_TIERS` | Unset | Spare sizes as a JSON list, replacing `DURABLE_ACTORS_SPARE_IDLE`: `[{"cpuMillis":250,"cpuLimitMillis":null,"memoryMiB":256,"memoryLimitMiB":256,"warm":2},{"cpuMillis":250,"cpuLimitMillis":null,"memoryMiB":512,"memoryLimitMiB":512,"warm":1}]`. Each tier keeps `warm` ready sandboxes per image and region. Every field is required; a `null` `cpuLimitMillis` leaves CPU uncapped. An actor starts on a spare only when its requests and limits equal a tier, counting the limits it inherits from the default actor size; other sizes start a new sandbox. Tiers must differ, and their `warm` counts together must not exceed the fleet budget. |
| `DURABLE_ACTORS_SPARE_FLEET_MAX` | `256` | Maximum unassigned spares across pools and tiers. Active actors do not count against this budget. |
| `DURABLE_ACTORS_SPARE_MAX_STARTING` | `32` | Maximum simultaneous spare starts across pools and tiers. The pool that has waited longest starts first, so a busy tier cannot starve another. |
| `DURABLE_ACTORS_SPARE_REFILL_INTERVAL_MS` | `1000` | How often the pool manager refills spare pools; 50–60000 ms. Shorter intervals replace claimed spares sooner and query PostgreSQL more often. |
| `DURABLE_ACTORS_SPARE_RETIRE_CONCURRENCY` | `64` | Retired spares the pool manager deletes at once; 1–1024. Retiring spares count against the fleet maximum until deleted. |
| `DURABLE_ACTORS_SPARE_REAP_INTERVAL_MS` | `30000` | How often the pool manager drops stopped spares and hosts from the registry; 500–600000 ms. Each pass inspects every registered sandbox: a Modal API call, but only a local read on GKE. |
| `DURABLE_ACTORS_SPARE_POD_REAP_INTERVAL_MS` | `1000` | How often the pool manager deletes finished sandboxes; 100–60000 ms. On GKE each pass reads the shared pod watch and only finished pods cost an API call; Modal sandboxes end on their own. |
| `DURABLE_ACTORS_GKE_REAP_CONCURRENCY` | `64` | Finished GKE pods the pool manager deletes at once; 1–1024. |
| `DURABLE_ACTORS_SPARE_TTL_SECONDS`      | `600`   | Unassigned host lifetime; 30–3600 seconds.                                                                                                                                                                                                                                                  |
| `DURABLE_ACTORS_HOST_CPU_MILLIS` | `250` | Default actor CPU request in millicores, for actors that set none. Spares use it unless tiers are set. |
| `DURABLE_ACTORS_HOST_CPU_LIMIT_MILLIS`  | Unset   | Default actor CPU limit; at least the request. Unset leaves CPU uncapped.                                                                                                                                                                                                                   |
| `DURABLE_ACTORS_HOST_MEMORY_MIB` | `256` | Default actor memory request in MiB, for actors that set none. Spares use it unless tiers are set. |
| `DURABLE_ACTORS_HOST_MEMORY_LIMIT_MIB`  | Request | Default actor memory limit; at least the request.                                                                                                                                                                                                                                           |
| `DURABLE_ACTORS_SANDBOX_MIN_CPU_MILLIS` | `125`   | Smallest `@Compute` CPU request or limit a deployment may set, in millicores.                                                                                                                                                                                                               |
| `DURABLE_ACTORS_SANDBOX_MAX_CPU_MILLIS` | `4000`  | Largest `@Compute` CPU request or limit a deployment may set, in millicores.                                                                                                                                                                                                                |
| `DURABLE_ACTORS_SANDBOX_MIN_MEMORY_MIB` | `256`   | Smallest `@Compute` memory request or limit a deployment may set, in MiB.                                                                                                                                                                                                                   |
| `DURABLE_ACTORS_SANDBOX_MAX_MEMORY_MIB` | `4096`  | Largest `@Compute` memory request or limit a deployment may set, in MiB.                                                                                                                                                                                                                    |
| `DURABLE_ACTORS_REGION`                 | Unset   | Default region for new actors. Without a decorator region override, explicit assignments must match it; existing actors keep their saved home.                                                                                                                                              |
| `DURABLE_ACTORS_HOME_REGION`            | Unset   | Region requested by a trusted backend. Omit to use the actor's saved home or the server default.                                                                                                                                                                                            |

## Organization actor limits

Hosted control planes enable per-organization limits by default, shared by every project whose deployment names that `organizationId`; local development requires explicit opt-in. Controllers share Redis for enforcement, or use memory when Redis is absent (single controller only).

| Variable | Default | Description |
| --- | --- | --- |
| `DURABLE_ACTORS_ORGANIZATION_LIMITS_ENABLED` | `true` hosted; `false` local | Enable activation limits. |
| `DURABLE_ACTORS_ORGANIZATION_MAX_ACTIVE_ACTORS` | `500` | Maximum starting, running, and draining activations. |
| `DURABLE_ACTORS_ORGANIZATION_ACTOR_STARTS_PER_SECOND` | `50` | Sustained start rate, including waking dormant actors. |
| `DURABLE_ACTORS_ORGANIZATION_ACTOR_START_BURST` | `100` | Start-token capacity, initially full. |

Positive integer limits also map to the Helm chart's `organizationLimits` values. Each invocation, WebSocket, or alarm that starts a sandbox consumes one start token and active slot; warm deliveries consume neither. A confirmed lifecycle stop releases its slot; a slot also expires 35 seconds after its host's last report, or 3 minutes after launch if the host never reports. Rejections return `429` with `actor_quota_exceeded` or `actor_start_rate_limited`; rate rejections include `Retry-After`. Backend failures block new starts with `503`.

Operators can override hosted defaults directly in PostgreSQL without restarting:

```sql
INSERT INTO durable_actors_organization_limits
    (organization_id, max_active_actors, actor_starts_per_second, actor_start_burst)
VALUES ('my-organization', 20000, 500, 1000)
ON CONFLICT (organization_id) DO UPDATE SET
    max_active_actors = EXCLUDED.max_active_actors,
    actor_starts_per_second = EXCLUDED.actor_starts_per_second,
    actor_start_burst = EXCLUDED.actor_start_burst;
```

`NULL` inherits the environment default; deleting the row restores all defaults. Lowering capacity blocks additional starts while existing hosts continue serving. Overrides are operator-only; local opt-in uses environment defaults.

Every deployment must have a valid `organization_id`; local development uses `local`. Upgrading to this schema copies each project override to its organization, keeping the highest value per setting, and drops `durable_actors_project_limits`. Startup fails without changes, listing the affected projects, while any deployment lacks a valid organization or any project override lacks a deployment. Redeploy those projects with `organizationId` before upgrading; a redeploy replaces their hosts, so none keep credentials without an organization.

## Authentication

| Variable                                | Default                        | Description                                                                        |
| --------------------------------------- | ------------------------------ | ---------------------------------------------------------------------------------- |
| `DURABLE_ACTORS_JWT_KEY_ID`             | `primary`                      | Signing key identifier.                                                            |
| `DURABLE_ACTORS_JWT_ISSUER`             | `durable-actors-control-plane` | Token issuer. Changing it invalidates tokens that running hosts and sessions hold. |
| `DURABLE_ACTORS_AUTHORITY_JWT_AUDIENCE` | `durable-actors-authority`     | Server authentication audience.                                                    |
| `DURABLE_ACTORS_INVOKE_JWT_AUDIENCE`    | `durable-actors-invoke`        | Actor-call audience.                                                               |
| `DURABLE_ACTORS_JWT_MAX_TTL_SECONDS`    | `86400`                        | Positive maximum credential lifetime in seconds.                                   |

The control plane and the pool manager sign every request they make to a Firecracker node's agent with the signing key. Each request carries its own ticket, which names the node, the SHA-256 of the certificate its agent serves with, the request's method and path and the SHA-256 of its body, and expires after 60 seconds. An agent verifies tickets with the control plane's public keys, which it fetches from `/.well-known/jwks.json` under `FC_AGENT_CONTROL_PLANE_URL` when it starts, every ten minutes after, and once more when a ticket names a key it lacks. It answers `503` until it has the keys and `401` to a request without a valid ticket for it. Where the control plane sets `DURABLE_ACTORS_JWT_ISSUER` or `DURABLE_ACTORS_AUTHORITY_JWT_AUDIENCE`, set `FC_AGENT_JWT_ISSUER` and `FC_AGENT_AUTHORITY_JWT_AUDIENCE` on the agents to the same values.

An agent serves its API over TLS. It makes a key and a self-signed certificate that names its node when it starts and keeps neither on disk. The control plane and the pool manager accept a certificate only from the agent that proved it its own. When they first reach an agent's pod, they note the certificate it presents and ask for `GET /identity` over a connection that accepts that certificate alone, with a ticket that names it. The agent answers with its pod's service-account token for the audience `durable-actors-firecracker-agent`, read from `FC_AGENT_IDENTITY_TOKEN_FILE`. They verify the token with the cluster's service-account keys, which they read from the Kubernetes API at `/openid/v1/jwks`, and check that it is bound to the pod they listed, by namespace, name, UID and node. Every later request to that pod accepts only that certificate. An agent that has not proven its certificate gets no VMs, and one that restarts proves its new certificate before it gets any.

| Variable                       | Default  | Description                                                                                                                                                                                        |
| ------------------------------ | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `FC_AGENT_IDENTITY_TOKEN_FILE` | Required | File that holds the agent pod's projected service-account token for the audience `durable-actors-firecracker-agent`. The kubelet keeps it fresh and the agent reads it for each `GET /identity`. |

## Kubernetes hosting

Use the [self-hosting guide](../self-hosting.md) and [Helm chart](../../charts/durable-actors/README.md) to run on GKE Sandbox with PostgreSQL and one Standard GCS bucket. One controller handles HTTP and WebSockets, and actor pods start on demand. The chart sets `DURABLE_ACTORS_SPARE_IDLE=0`, or `DURABLE_ACTORS_SPARE_TIERS` from `actors.tiers`; the runtime's standalone default above remains 64.

| Variable | Description |
| --- | --- |
| `DURABLE_ACTORS_PROCESS_ROLE` | `control_plane` serves the API; `pool_manager` fills, trims and cleans up the warm pool with the same settings and must run as exactly one replica. In Rapid mode the pool manager also deletes history that bases cover. `socket_edge` only holds browser WebSockets; see [Socket edges](#socket-edges). The provider assigns actor/spare roles. |
| `DURABLE_ACTORS_CONTROL_PLANE_BIND` | Listen address, `0.0.0.0:7100` in the chart. |
| `DURABLE_ACTORS_ALARM_POLL_INTERVAL_MS` | Interval for checking due alarms, default `100` milliseconds. The chart sets it from `alarms.pollIntervalMs`. Shorter intervals reduce polling delay and increase database load. |
| `DURABLE_ACTORS_MAX_INVOKE_BYTES` | Largest actor call, default `33554432` (32 MiB). Invoke request bodies over it get `413 payload_too_large`; actor-to-actor calls whose arguments exceed it fail with `payload_too_large`. |
| `DURABLE_ACTORS_CONTROL_PLANE_URL` | Private Kubernetes Service origin reachable from sandboxes. |
| `DURABLE_ACTORS_GATEWAY_ACCEPT_CONNECTIONS` | Whether this process accepts browser WebSockets; defaults to `true`. |
| `DURABLE_ACTORS_PUBLIC_URL` | Public HTTPS origin for client invocation and socket routing. |
| `DURABLE_ACTORS_POSTGRES_URL` | Registry and spare bookkeeping database; the user needs migration privileges. |
| `DURABLE_ACTORS_ANALYTICS_BACKEND` | Telemetry backend: `none` (default) or `clickhouse`. ClickHouse stores request spans, actor logs, and actor inventory; with `none`, request and log endpoints return empty results. PostgreSQL remains required for control-plane bookkeeping. |
| `DURABLE_ACTORS_OTLP_ENDPOINT` | OpenTelemetry Collector gRPC endpoint passed to actor hosts as `OTEL_EXPORTER_OTLP_ENDPOINT`. Hosts export request spans and actor logs there with their host token; unset disables export. |
| `DURABLE_ACTORS_PLATFORM_TELEMETRY_ENDPOINT` | Collector gRPC endpoint where the control plane reports deployments, WebSocket opens and closes, and a gateway heartbeat every 10 seconds. It republishes every current deployment on startup. Requires `DURABLE_ACTORS_PLATFORM_TELEMETRY_TOKEN_FILE`, a projected service-account token sent on every export. The chart sets both when `telemetry.collector.platform.issuer` is set; unset disables reporting. |
| `DURABLE_ACTORS_CLICKHOUSE_URL` | ClickHouse HTTP(S) endpoint, required for the ClickHouse backend. |
| `DURABLE_ACTORS_CLICKHOUSE_DATABASE` | Existing ClickHouse database. The application user needs SELECT, INSERT, CREATE TABLE, CREATE VIEW, and ALTER TABLE privileges in it. |
| `DURABLE_ACTORS_CLICKHOUSE_USER` | ClickHouse application user. |
| `DURABLE_ACTORS_CLICKHOUSE_PASSWORD` | ClickHouse application password. Supply through a secret. |
| `DURABLE_ACTORS_USAGE_TOPIC` | Optional Pub/Sub topic, `projects/<gcp-project>/topics/<topic>`, for actor activation usage. Unset disables publishing. The control plane uses Application Default Credentials with publisher access to this topic. |
| `DURABLE_ACTORS_EVENTS_TOPIC` | Optional Pub/Sub topic, `projects/<gcp-project>/topics/<topic>`, for [platform events](#published-events): sandbox kills and MCP feedback. Unset disables publishing. The pool manager and control plane use Application Default Credentials with publisher access to this topic. |
| `DURABLE_ACTORS_POSTGRES_MAX_CONNECTIONS` | PostgreSQL pool size per process, default `8`, range 1–1,000. The chart sets it from `postgres.maxConnections`. Invocation routing and alarm polling share the pool. Budget the database's connection limit for this pool size times the controller replica count, plus other database clients. |
| `DURABLE_ACTORS_REDIS_URL` | Redis that carries socket messages between processes; required with more than one. `redis://host:6379`, or `rediss://:password@host:6378` for TLS. If the connection drops, the process closes its sockets with `1012` and browsers reconnect. Unset, a single process keeps everything in memory. The chart reads it from the key named by `redis.urlSecretKey`. |
| `DURABLE_ACTORS_REDIS_CA_CERT` | PEM CA for a `rediss://` server with a private CA, such as Memorystore. The chart reads it from the key named by `redis.caSecretKey`. |
| `DURABLE_ACTORS_PERSISTENCE` | `standard` by default. Select `rapid` for Rapid append logs with SQLite bases in Standard. |
| `DURABLE_ACTORS_BUCKET` | Standard GCS bucket for bucket-stored ownership and, in Standard mode, immutable state snapshots. |
| `DURABLE_ACTORS_OWNERSHIP_STORE` | Where actor ownership records live: `bucket` (default) or `postgres`. `bucket-to-postgres` moves a running installation's records into PostgreSQL; see [Actor ownership](../../charts/durable-actors/README.md#actor-ownership). The chart uses `storage.ownership`. |
| `DURABLE_ACTORS_MANIFEST_STORE` | Where Rapid log manifests live: `bucket` (default) or `postgres`. `bucket-to-postgres` moves a running installation's manifests into PostgreSQL; see [Rapid log manifests](../../charts/durable-actors/README.md#rapid-log-manifests). The chart uses `storage.manifests`. |
| `DURABLE_ACTORS_ARTIFACT_BUCKET` | Immutable compiled actor code. Defaults to `DURABLE_ACTORS_BUCKET` in Standard mode; the chart uses that bucket in both modes. |
| `DURABLE_ACTORS_ARCHIVE_BUCKET` | Required only in Rapid mode: the Standard GCS bucket for sealed heads, SQLite bases and, unless `DURABLE_ACTORS_MANIFEST_STORE` is `postgres`, log manifests. The chart uses `storage.bucket`. |
| `DURABLE_ACTORS_RAPID_BUCKETS` | Required only in Rapid mode: JSON array of one or two `{ "bucket": "name", "zone": "us-west4-a" }` placements in distinct zones. Every configured zone must durably flush before acknowledgment. With one zone, changes since an actor's last base are unavailable while that zone is down. |
| `DURABLE_ACTORS_RAPID_PLACEMENT` | Rapid only: `all` (default) writes every configured zone. `nearest` needs two zones, usually in different regions: at assignment the host opens its log in both, keeps the first to open, and writes only there for the session. The chart uses `storage.rapid.placement`. |
| `DURABLE_ACTORS_ARCHIVE_BATCH_BYTES` | Largest byte range a restore reads at once from log batches older hosts archived, default `16777216`. |
| `DURABLE_ACTORS_NODE_CACHE_BASE_BUCKET` | Node cache only: the Standard bucket it uploads parked databases to as bases when their hosts find one due, and downloads each restoring actor's newest base from with its own identity. Unset, it uploads nothing and restores read the base with the host's token. The chart sets it to `storage.bucket` in Rapid mode with `nodeCache.googleServiceAccount`. A Firecracker VM's cache ignores it: the host's token uploads the base to `DURABLE_ACTORS_ARCHIVE_BUCKET` while the host parks. A host that parks because its actor went idle gives the upload about five minutes, which fits a 10 GB database at the slowest transfer rate storage operations allow; one asked to stop gives it eight seconds, which fits 256 MiB. A database too large for its time is not uploaded, and its base stays due. |
| `DURABLE_ACTORS_SWEEP_MIN_AGE_HOURS` | Pool manager, Rapid mode: how old Rapid history, archived history and superseded bases must be before the sweeper deletes what a base covers, default `720`. The chart uses `historySweeper.minAgeHours`. |
| `DURABLE_ACTORS_SWEEP_INTERVAL_SECONDS` | Pool manager, Rapid mode: time between passes, default `3600`. The chart uses `historySweeper.intervalSeconds`. |
| `DURABLE_ACTORS_SWEEP_DRY_RUN` | Pool manager, Rapid mode: `true` logs what each pass would delete without deleting it. The default is `true`. The chart uses `historySweeper.dryRun`. |
| `DURABLE_ACTORS_GKE_NAMESPACE` | Dedicated sandbox namespace; the chart defaults to `<release-namespace>-<release-name>`. |
| `DURABLE_ACTORS_GKE_ZONE` | Actor placement zone, for example `us-west4-a`; the runtime infers the canonical compute region. The chart sets this from `placement.zone`. |
| `DURABLE_ACTORS_GKE_ZONES` | Advanced alternative to `GKE_ZONE`: JSON map from canonical compute region to eligible Google zones, such as `{"north-america-west":["us-west4-a","us-west4-b"]}`. A single zone string per region is also accepted. Configure only one of the two placement variables. |
| `DURABLE_ACTORS_GKE_RUNTIME_CLASS` | RuntimeClass of sandbox pods, default `gvisor` (the class GKE provides). gVisor's own memory counts against a pod's limit, and GKE's class declares no overhead for it. To add it on top of the limit, create a RuntimeClass with the `gvisor` handler, the same scheduling as GKE's class and an `overhead.podFixed.memory`, and name it here. Under any other class than `gvisor` the pods carry the volume mount annotations GKE adds only for its own. |
| `DURABLE_ACTORS_GKE_POD_ANNOTATIONS` | JSON object of annotations added to every sandbox pod, for cluster tooling such as a log agent. The pool manager's own gVisor annotations take precedence. The chart sets it from `actors.podAnnotations`. |
| `DURABLE_ACTORS_TYPESCRIPT_IMAGE` | TypeScript actor OCI image pinned by SHA-256 digest; selected for compiled `.mjs` artifacts. |
| `DURABLE_ACTORS_PYTHON_IMAGE` | Python actor OCI image pinned by SHA-256 digest; selected for compiled `.pyz` artifacts. |
| `DURABLE_ACTORS_EXECUTOR_RUNTIME` | Set by actor images to `typescript` or `python`; selects the executor before a warm spare is assigned. Native hosts infer it from the compiled entrypoint. |
| `DURABLE_ACTORS_JWT_SIGNING_KEY` | Shared base64 Ed25519 PKCS#8 key; stable across restarts. |
| `GOOGLE_APPLICATION_CREDENTIALS` | Optional ADC file; use Workload Identity on GKE. |

Standard mode rejects Rapid bucket and archive settings. Storage mode and bucket identities are fixed for existing actor ownership records; changing them requires a planned data migration. See [Rapid configuration](../self-hosting.md#speed-up-writes-with-gcs-rapid) for bucket creation, IAM, and chart values.

### Host lifecycle reports

Upgraded hosts report `started` after activation, `heartbeat` every 10 seconds, `draining` before executor shutdown, and `stopped` after the storage shutdown attempt. Reports contain the ownership epoch, a per-session sequence, activation/report timestamps, requested resources, residency, and waiting operations. The sandbox provider supplies resources through the internal `DURABLE_ACTORS_HOST_RESOURCES` JSON environment variable. Each report has a one-second timeout and is best effort.

The control plane derives project, actor, host, session, and region from the authenticated host token without reading ownership. This allows a stop report after ownership release. All dashboard inventory comes from lifecycle reports. Without ClickHouse, and in local development, inventory uses a bounded in-memory cache (10,000 actors, 24-hour idle expiry). This POC cache is local to each control-plane process, resets on restart, and contains only reports received by that replica. Use ClickHouse for shared, persistent inventory across replicas.

With ClickHouse enabled, dashboard inventory and request analytics come from ClickHouse, deployed actor classes from the deployments the control plane reports, and WebSocket connections from the events gateways report. PostgreSQL stays the source of truth for running deployments. A connection without a recorded close is open while its gateway keeps reporting, and lost once it has been silent for 30 seconds. Inventory reads never fall back to GCS in any mode: an actor without a report is absent from lifecycle inventory, while a ClickHouse read error is returned to the dashboard. A report older than 35 seconds is shown as unknown unless it is a confirmed `stopped` report, which remains dormant. Explicit state inspection reads GCS, and authoritative ownership reads the configured ownership store.

The control plane claims an actor's ownership before it assigns a host, and concurrent requests for the same actor wait for that host instead of starting their own. Hosts renew and release their leases through the control plane on the configured lease schedule (60 seconds, renewed every 10). Residency and waiting operations travel only in lifecycle reports, not in ownership records, so changes to them cause no renewals. The dashboard applies each lifecycle report from its live event stream.

`draining` and `stopped` reports also record routing hints in the configured Redis, independently of analytics persistence. Hints identify the actor, host, session, and ownership epoch; late heartbeats cannot clear them, and a late draining report cannot undo a stop. All control-plane replicas must use the same Redis. Hints expire after the configured maximum JWT lifetime plus 60 seconds. Without Redis, hints use a process-local cache capped at 100,000 sessions; a Redis error logs a warning and uses the existing lease and host checks.

Discovery and cached HTTP/socket routes check these hints. A cached HTTP invocation to a shutting-down session returns `not_executed` with `host_unavailable`; sockets discard the cached route and resolve again. Discovery waits for handoff for up to 30 seconds, watching the hint while draining and rechecking authoritative ownership after a stop report or the observed lease expiry. A stop report never releases ownership or permits replacement while its lease remains active. Missing shutdown reports retain the existing host-rejection/retry behavior.

Deploy lifecycle-capable control planes before upgraded host images, then enable ClickHouse inventory once hosts can report. Existing ClickHouse installations switch inventory readers when upgrading to this version. Actors appear as their upgraded hosts report; there is no historical backfill. See the [chart configuration](../../charts/durable-actors/README.md#clickhouse-analytics) for credentials and rollout details.

### Usage events

Deployment registration requires `organizationId` from the upstream service. The control plane persists it with the deployment and binds it into host credentials. Lifecycle analytics and usage updates take it from the authenticated host, including refreshed credentials and estimated stops, without a per-event deployment lookup. Pub/Sub also includes it as an `organizationId` message attribute alongside `projectId`. Changing the organization changes the host configuration; existing activations retain their original attribution.

Coordinate this API upgrade with the upstream deployment service: older control planes reject the new field, and the upgraded API rejects requests without it. Hold deployment registrations and secret rotations while upgrading the control plane and configured host images, then upgrade the upstream service and resume registrations. If that service pins the runtime version, update its pin to the published release before deploying it.

Existing deployments have null organization attribution until re-registered; there is no inferred ownership or historical backfill. Consumers must exclude unattributed events from organization billing. Local development uses `local`.

Setting `DURABLE_ACTORS_USAGE_TOPIC` publishes `started` and `stopped` reports to Pub/Sub, independently of the analytics backend. Heartbeats and draining reports are published as usage only when correcting an estimated stop. Both warm-spare and on-demand activations report through the same host lifecycle path. Usage covers activation through shutdown, including idle time while assigned; it excludes time spent waiting as an unassigned spare and measures allocated resources, not actual CPU utilization. Token grants and usage enforcement belong to the external consumer.

Each message contains the lifecycle event with four additional fields:

| Field | Meaning |
| --- | --- |
| `organizationId` | Owning organization supplied at deployment. |
| `usageId` | Stable `<hostId>:<sessionId>` activation ID, shared by its start and stop. |
| `revision` | `2 * sequence` for a host report; `2 * sequence + 1` for an estimated stop based on that report. Higher revisions replace lower revisions for the same activation. |
| `endedAtMs` | `null` for start or a correction from a live host; the real or estimated stop timestamp for stop. |
| `estimated` | `true` when silence caused an estimated stop; `false` for host reports. |

The event includes `eventId`, `actor` (`project_id`, `actor_name`, `actor_id`), `hostId`, `sessionId`, `ownerEpoch`, `region`, `kind`, `sequence`, `startedAtMs`, `occurredAtMs`, `receivedAtMs`, `resources`, `resident`, and `waiting`. Resources use `cpuMillis` and `memoryMib` for requests, plus optional `cpuLimitMillis` and `memoryLimitMib`. Pub/Sub attributes `projectId` and `eventId` support filtering and deduplication. The topic's Google Cloud project can differ from the actor's project.

Consumers should upsert by actor project, actor identity, and `usageId`, accepting only a higher `revision`. Messages can be duplicated or arrive out of order; do not sum every message. A stop contains the complete interval even if its start was missed: duration is `endedAtMs - startedAtMs`. For example, 3,000 ms at 500 millicores is 1.5 allocated CPU-seconds; at 768 MiB it is 2,304 MiB-seconds. Sum completed activations to roll up usage by actor, project, and organization.

Publishing runs in the background, waits up to five seconds for acknowledgment, and logs failures without blocking lifecycle recording or routing. This POC has no durable outbox or replay; a controller exit or failed publication can lose events. No history is backfilled.

When usage publishing is enabled, controllers retain each session's latest report in shared Redis and check for missing stops every 10 seconds, claiming up to 128 overdue sessions per controller per pass. After 35 seconds without a report, an estimated stop uses the last report's `occurredAtMs` as its end time. It retains that report's sequence, appends `:estimated` to its event ID, and uses the reconciliation time as `receivedAtMs`. It does not count the silence window as usage.

The next newer heartbeat or draining report reopens the usage interval (`endedAtMs: null`, `estimated: false`); a real stop replaces the estimate with the actual end time. Consumers must replace or retract the previous contribution when processing a higher revision, including reopening a previously closed interval. Duplicate and older reports do not extend the freshness window. Redis atomically coordinates reports and expiry across replicas; session records expire after 24 hours without an update. Enable Redis persistence to retain this state across Redis restarts. Without Redis, reconciliation uses a process-local cache capped at 100,000 sessions that resets on restart.

Estimates affect only usage publications. ClickHouse retains the actual lifecycle reports, stale dashboard entries stay unknown, and estimated stops neither create routing hints nor release ownership. Reconciliation performs no GCS or PostgreSQL reads. Redis errors log warnings; start/stop publishing and the other lifecycle paths continue, but reconciliation and heartbeat corrections require the session state to be available.

### Published events

Setting `DURABLE_ACTORS_EVENTS_TOPIC` publishes platform events to Pub/Sub for services outside the control plane. Each message is one event as the `observe/events` stream sends it, with its project and an ID:

```json
{
  "eventId": "5f0c7a…",
  "projectId": "project-1",
  "type": "kill",
  "item": {
    "actorName": "Room",
    "actorId": "lobby",
    "atMs": 1700000000000,
    "reason": "out_of_memory"
  }
}
```

`eventId` is the SHA-256 of the recorded event, the same each time one event is reported; the Pub/Sub attributes `projectId`, `eventId` and `type` repeat the message's. Two types are published:

- `kill`, with a `reason` of `out_of_memory`, `out_of_disk`, `evicted` or `killed`.
- `feedback`, what a developer sends with the MCP `send_feedback` tool: `{ "organizationId": "org-1", "atMs": 1700000000000, "message": "Deploys are slow" }`.

Subscribers must ignore the types and fields they do not know.

The pool manager reports kills, and only for Kubernetes sandboxes. When it restarts it publishes the kills it still sees again under their original `eventId`, so subscribers must skip the IDs they have handled. The control plane that serves the MCP request publishes its feedback. Publishing is best effort: a failed publication, a process that exits, or a kill whose actor takes over two seconds to read can lose an event.

## Firecracker data plane

Set `DURABLE_ACTORS_SANDBOX_PROVIDER=firecracker` to run each actor in its own Firecracker microVM. Every node of the Firecracker node pool runs one agent, the runtime binary with `DURABLE_ACTORS_PROCESS_ROLE=firecracker_agent`, which starts, parks and stops the node's VMs. The control plane and the pool manager find agents by listing pods and reach them as described under [Authentication](#authentication). `DURABLE_ACTORS_GKE_ZONE` or `DURABLE_ACTORS_GKE_ZONES` name the region the actors run in.

| Variable | Default | Description |
| --- | --- | --- |
| `DURABLE_ACTORS_FIRECRACKER_NAMESPACE` | Required | Namespace of the agent pods. |
| `DURABLE_ACTORS_FIRECRACKER_AGENT_SELECTOR` | Required | Label selector of the agent pods. |
| `DURABLE_ACTORS_FIRECRACKER_AGENT_PORT` | `7200` | Port of the agents' API. |
| `DURABLE_ACTORS_FIRECRACKER_PLACEHOLDER_DEPLOYMENT` | Unset | Deployment with one placeholder pod per node, which the cluster autoscaler follows. The pool manager sets its replicas to size the node pool. Unset, the pool manager leaves the node pool's size alone. |
| `DURABLE_ACTORS_FIRECRACKER_PLACEHOLDER_NAMESPACE` | The agents' namespace | Namespace of the placeholder Deployment. |
| `DURABLE_ACTORS_FIRECRACKER_MIN_NODES` | `2` | Fewest nodes the pool manager sizes the pool to; 1–1000. |
| `DURABLE_ACTORS_FIRECRACKER_MAX_NODES` | `24` | Most nodes the pool manager sizes the pool to; 1–1000 and at least the minimum. |

The agent reads its own settings. Besides those under [Authentication](#authentication), [Firecracker VM sizes](#firecracker-vm-sizes) and [Firecracker scratch disks](#firecracker-scratch-disks):

| Variable | Default | Description |
| --- | --- | --- |
| `FC_AGENT_NODE` | Required | The Kubernetes node's name, which tickets name. |
| `FC_AGENT_POD_IP` | Required | The agent pod's address, where callers reach the node's VMs. |
| `FC_AGENT_CONTROL_PLANE_URL` | Required | Control-plane origin that VMs' hosts call and the agent loads the ticket keys from. |
| `FC_AGENT_JWT_ISSUER` | `durable-actors-control-plane` | Issuer of the control plane's tickets. |
| `FC_AGENT_AUTHORITY_JWT_AUDIENCE` | `durable-actors-authority` | The control plane's authority audience, from which tickets' audience follows. |
| `FC_AGENT_BIND` | `0.0.0.0:7200` | Listen address of the agent's API. |
| `FC_AGENT_DIR` | `/var/lib/fc-agent` | Directory on the node's local SSD for templates, code snapshots, jails and parked databases, on one filesystem. |
| `FC_AGENT_SLOTS` | `256` | VMs the node runs at most, each in a network namespace of its own; at most 6383. Slot `n` is reached on the node's ports `20000 + 2n` and `20001 + 2n`. |
| `FC_AGENT_WARM_VMMS` | `128` | Firecracker processes kept started and jailed on free slots, so a VM start only moves its files in and loads its snapshot. |
| `FC_AGENT_RESTORE_CONCURRENCY` | `128` | VM starts the node runs at once; more wait their turn. |
| `FC_AGENT_READY_TIMEOUT_MS` | `60000` | How long a restored VM's guest waits for its host to report ready. |
| `FC_AGENT_DRAIN_SECONDS` | `900` | How long a draining agent's VMs get to go idle before their hosts are asked to stop. |
| `FC_AGENT_GUEST_PAGES` | `shared` | What backs guest memory: `huge`, 2 MiB pages from the node's huge-page pool that the agent fills from the snapshot; `small`, 4 KiB pages of ordinary memory that the agent fills, so a VM holds only the pages it was given; `shared`, 4 KiB pages Firecracker maps from the snapshot file, shared by VMs until they write. Where it is unset, `FC_AGENT_HUGE_PAGES=1` selects `huge`. |
| `FC_AGENT_PRELOAD_MEMORY` | `1` with `huge` pages, `0` otherwise | With `huge` or `small` pages, `1` has the agent load all of a restored VM's memory behind it, not only the pages the VM asks for. |
| `FC_AGENT_NUMA_PIN` | `0` | `1` pins each slot's VMs to one NUMA node, alternating, so a VM's memory is local to its vCPUs. |
| `FC_AGENT_PARKED_RETENTION_SECONDS` | `259200` | How long an idle actor's database disk stays on the node for its next wake there. |
| `FC_AGENT_PARKED_DISK_SHARE` | `0.8` | Share of the disk above which parked databases are evicted, oldest first. |
| `FC_AGENT_CODE_BUDGET_MIB` | `20480` | Disk the node's code disks and code snapshots may hold; above it the least recently used go. |
| `FC_AGENT_CODE_KEPT_PER_PROJECT` | `16` | Code disks and snapshots kept for one project, one for each VM size and deployment. |
| `FC_AGENT_CODE_BUILDS_PER_PROJECT` | `2` | Code snapshot builds one project may have running or waiting. |
| `FC_AGENT_GUEST_DNS` | `169.254.169.254` | Resolver VMs use, the one metadata-range address they reach. |
| `FC_AGENT_EGRESS_ALLOW` | Unset | Space-separated `ip:port` destinations VMs may reach although their addresses are private, such as the control plane's. |
| `FC_AGENT_EGRESS_DENY` | Unset | Space-separated CIDRs VMs may not reach besides the private, link-local, metadata, multicast and reserved ranges, such as the cluster's Pod and Service ranges where those are public. |
| `FC_INGRESS_SOURCES` | Unset | Comma-separated CIDRs that may reach VMs through the node's ports. Unset, any address that reaches the node may. The node itself always may. |
| `FC_AGENT_OTLP_ENDPOINT` | Unset | Collector endpoint VMs' hosts export request spans and actor logs to. |
| `FC_AGENT_CODE_CACHE_URL` | Unset | A cache shared by the node's VMs that their hosts fetch actor code through. Unset, each VM's own cache fetches it. |
| `FC_AGENT_GUEST_BOOT_ARGS` | Unset | Appended to every VM's kernel command line. |
| `FC_AGENT_PLATFORM_EVENTS_ENDPOINT` | Unset | Collector gRPC endpoint for the agent's platform events, such as VM kills. Unset, the agent reports neither events nor usage. |
| `FC_AGENT_PLATFORM_METRICS_ENDPOINT` | Required with events | Collector HTTP endpoint for each VM's CPU and memory usage. |
| `FC_AGENT_PLATFORM_TOKEN_FILE` | Required with events | Projected service-account token the agent shows the collector. |
| `FC_AGENT_FIRECRACKER`, `FC_AGENT_JAILER`, `FC_AGENT_KERNEL`, `FC_AGENT_ROOTFS`, `FC_AGENT_SLOT`, `FC_AGENT_NETNS_SCRIPT` | `/work/firecracker`, `/work/jailer`, `/work/vmlinux`, `/work/rootfs.ext4`, `/work/slot.ext4`, `/work/netns.sh` | The files the agent image provides: Firecracker, its jailer, the guest kernel and root filesystem, the empty database disk and the network setup script. |

Each VM's database disk and network have rate limits. A rate of `0` removes its limit. A VM spends its burst once, before the rate applies; the default bursts let a waking actor restore up to 4 GiB first.

| Variable | Default | Description |
| --- | --- | --- |
| `FC_AGENT_SLOT_DISK_MIB_PER_S` | `128` | MiB per second read from and written to the database disk. |
| `FC_AGENT_SLOT_DISK_BURST_MIB` | `4096` | MiB the database disk moves before its rate applies. |
| `FC_AGENT_SLOT_DISK_OPS_PER_S` | `32000` | Requests per second to the database disk. |
| `FC_AGENT_SLOT_DISK_BURST_OPS` | `1000000` | Requests to the database disk before its rate applies. |
| `FC_AGENT_NET_RX_MIB_PER_S` | `128` | MiB per second the VM receives. |
| `FC_AGENT_NET_RX_BURST_MIB` | `4096` | MiB the VM receives before its rate applies. |
| `FC_AGENT_NET_TX_MIB_PER_S` | `64` | MiB per second the VM sends. |
| `FC_AGENT_NET_TX_BURST_MIB` | `256` | MiB the VM sends before its rate applies. |

## Firecracker VM sizes

An actor's Firecracker microVM has the actor's memory limit plus 128 MiB for the guest, rounded up to 128 MiB, and is placed at that full size: a node takes VMs while their sizes fit in `FC_AGENT_MEMORY_MIB`. With a CPU limit (`cpuLimitMillis` in `@Compute`) the VM has that many vCPUs rounded up, and its process may use the limit's CPU time in each 100 ms period across all of its threads. Without one it has `FC_AGENT_UNCAPPED_VCPUS` vCPUs and no quota, and uses whatever CPU the node has free.

An actor's CPU request (`cpuMillis` in `@Compute`, or `DURABLE_ACTORS_HOST_CPU_MILLIS` for an actor that sets none) is reserved: a node takes a VM only while the requests of its VMs fit in `FC_AGENT_CPU_MILLIS`, and when the node's CPU is busy each VM gets a share in proportion to its request. Snapshot builds get the smallest share.

A VM restores from the template of its shape, its vCPUs and memory, which each node builds once. A node builds the template of the default actor size, `FC_AGENT_DEFAULT_RESOURCES`, before it serves. When a deployment is registered, the control plane asks every node for the templates of up to 8 of its actors' sizes. The pool manager asks each node it has not asked yet for those of every current deployment, up to 32 sizes, those most deployments use first. A node builds them in the background, one at a time between the code snapshots it builds, and builds no more ahead once it holds 32 templates. A VM whose shape has no template yet waits for its build, which takes a few seconds.

The pool manager adds nodes when VMs take three quarters of the nodes' memory or of their CPU for requests, and gives up a node when one fewer would still be less than 35% full of both for 15 minutes.

| Variable                     | Default                                                  | Description                                                                                                 |
| ---------------------------- | -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `FC_AGENT_MEMORY_MIB`        | `16384`                                                  | Guest memory the node gives VMs, which their full sizes add up to at most. With `huge` guest pages, set it to the huge-page pool. |
| `FC_AGENT_CPU_MILLIS`        | The node's CPUs × 1000                                   | CPU the requests of the node's VMs add up to at most.                                                       |
| `FC_AGENT_UNCAPPED_VCPUS`    | The node's CPUs, ≤ 32                                    | vCPUs of a VM whose actor has no CPU limit.                                                                 |
| `FC_AGENT_DEFAULT_RESOURCES` | `{"cpuMillis":250,"memoryMib":256,"memoryLimitMib":256}` | The default actor size as resource limits JSON. Set it to the control plane's `DURABLE_ACTORS_HOST_*` size. |

## Firecracker scratch disks

Actor code in a Firecracker microVM can write files to `/scratch`, a 10 GiB disk that is erased whenever the actor's VM stops, idle or not, so it is empty on every wake. Actors in GKE Sandbox pods and Modal sandboxes have no `/scratch`.

| Variable                            | Default | Description                                                                                                                                                                     |
| ----------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `FC_AGENT_SCRATCH_MIB`              | `10240` | Size of each VM's scratch disk in MiB. `0` gives VMs none, and `/scratch` is then an empty read-only directory.                                                                 |
| `FC_AGENT_CODE_MIN_FREE_DISK_SHARE` | `0.1`   | Share of the agent's disk that stays free. Below it the agent builds no code snapshot, starts no VM and reports no free memory, so the control plane places VMs on other nodes. |

The scratch disk belongs to the executor's user alone, and programs written to it can run. A full disk fails writes with `ENOSPC`. On the node each VM's scratch disk is a sparse file in its jail that holds only what the VM writes, up to the scratch size while the VM runs. The agent deletes the file when the VM stops, and an agent that starts deletes every jail an earlier one left. Scratch disks have rate limits of their own, of the sizes `FC_AGENT_SLOT_DISK_MIB_PER_S`, `FC_AGENT_SLOT_DISK_BURST_MIB`, `FC_AGENT_SLOT_DISK_OPS_PER_S` and `FC_AGENT_SLOT_DISK_BURST_OPS` set for the actor's database disk.

## Secrets

A project's secrets are the environment variables its actor code reads. The control plane resolves them from a secret store while the actor's host starts. GKE Sandbox pods and Modal sandboxes receive them with the host's assignment, apart from the rest of the host's environment. A host holds them in memory until its executor has loaded the actor's code; they are never logged, and on GKE Sandbox and Modal they are never written to disk and a spare holds none before it is assigned.

For a Firecracker microVM the control plane resolves the secrets before it asks a node for the VM and sends them with that request, over the TLS connection to the node's agent. The agent hands them to the VM's host over the VM's vsock as the VM resumes, and the host's assignment carries none. The node builds each deployment's code snapshot with them in the executor's environment, so code that reads a secret as its module loads finds it, and later VMs of the deployment start from that snapshot with the secrets already in memory. The snapshot is a file on the node's local disk. A node keeps one per deployment, VM size and set of secret values: a VM starts only from a snapshot built with the secrets its host is assigned, and when a deployment's VM arrives with other values the node deletes the snapshots of that deployment and size built with the earlier ones. Snapshots that go unused for six hours are deleted, and a node that restarts keeps none.

| Variable | Default | Description |
| --- | --- | --- |
| `DURABLE_ACTORS_SECRET_STORE` | `none` | `none`, `google-secret-manager` or `postgres`. With `none`, actors start without secrets. |
| `DURABLE_ACTORS_SECRET_KEY_FILE` | Required with a store | Path of a file holding exactly 32 random bytes, the control plane's AES-256-GCM key. It encrypts cached secrets and, in the Postgres store, each project's row. Every replica mounts the same key. |
| `DURABLE_ACTORS_SECRET_STORE_GCP_PROJECT` | Required for `google-secret-manager` | Google Cloud project that holds the secrets. |
| `DURABLE_ACTORS_SECRET_STORE_SECRET_ID` | `project-{project_id}` | Secret Manager secret ID of a project's secrets; `{project_id}` stands for the project ID. |

**Google Secret Manager.** Each project has one secret whose latest version is a JSON object of names to string values. The control plane reads it with Application Default Credentials, which need `secretmanager.versions.access` (`roles/secretmanager.secretAccessor`) on those secrets. A project without the secret has no secrets.

**Postgres.** Each project has one row in the control plane's database, encrypted with the key file and bound to its project ID. Write it with the administrative secret:

- `PUT /v1/projects/{project_id}/secrets` replaces the project's secrets with the request's JSON object of names to string values.
- `DELETE /v1/projects/{project_id}/secrets` removes them.

Both answer `204`. The routes exist only with the Postgres store.

A deployment's `secretRefs` is the revision of the project's secret set: any list of strings that changes when the secrets do. Write the secrets first, then register the deployment with a new revision; actors that start afterwards receive the new set, and running actors keep theirs until they restart.

Resolved sets are cached for five minutes per project and revision, encrypted with the key file, in Redis when `DURABLE_ACTORS_REDIS_URL` is set and in the process's memory otherwise. A cache that is unreachable, or an entry that does not decrypt, logs a `secret_cache_unavailable` warning and the secrets come from the store. The `actor_host_provisioning` log event carries the time the resolve took as `secrets_ms`.

A store that cannot be read fails the actor's start before a host is assigned: the caller receives `503` with code `secrets_unavailable`, and the control plane logs a `secret_store_unavailable` warning with the project and the cause. For the next five seconds, starts for that project and revision fail the same way without reading the store or starting a sandbox. A project whose secret does not exist has no secrets; any other failed read is an error.

Names start with a letter or underscore and hold up to 255 letters, digits and underscores. A value holds up to 32 KiB and a project's names and values up to 64 KiB together. Names starting with `DURABLE_ACTORS_`, `DURABLE_OBJECT_`, `MODAL_`, `LD_` or `DYLD_`, and `NODE_OPTIONS`, `NODE_PATH` and `PATH`, belong to the runtime: the Postgres routes reject them and hosts never receive them.

Local development and the one-machine server run actor code with the server's own environment and accept only an empty `secretRefs`.

## Modal data plane

Set `DURABLE_ACTORS_SANDBOX_PROVIDER=modal` to run hosts on Modal. The default is `gke`.
Both providers use the same PostgreSQL spare pool, deployment API, actor runtime, and GCS storage.

| Variable | Default | Description |
| --- | --- | --- |
| `DURABLE_ACTORS_SANDBOX_PROVIDER` | `gke` | `gke`, `firecracker` or `modal`. See [Firecracker data plane](#firecracker-data-plane). |
| `DURABLE_ACTORS_MODAL_APP` | Required for Modal | Dedicated Modal App for this control-plane installation. |
| `DURABLE_ACTORS_MODAL_REGIONS` | Required for Modal | JSON mapping of canonical actor regions to Modal regions, e.g. `{"north-america-west":"us-west"}`. |
| `DURABLE_ACTORS_MODAL_TIMEOUT_SECONDS` | `3600` | Maximum sandbox lifetime, 120–86400 seconds, including time spent as a spare. |

Modal reads the active `~/.modal.toml` profile or `MODAL_TOKEN_ID` / `MODAL_TOKEN_SECRET`.
Its control-plane URL must be an HTTPS origin that carries gRPC. Proxies must preserve HTTP/2
and gRPC response trailers on `/durable_actors.v1.ActorControlPlaneService/*`. GKE zone settings
are unnecessary in Modal mode. CPU requests and limits are passed as Modal physical cores
(`cpu_millis / 1000`); memory requests and limits retain their MiB values.

Sandboxes run on GCP. Use a dedicated Modal App and PostgreSQL spare registry for each
installation; sharing a registry between providers is unsupported. Runtime images must be
accessible without private registry credentials.

Modal hosts receive a project's secrets from the configured [secret store](#secrets), like
every other host.
