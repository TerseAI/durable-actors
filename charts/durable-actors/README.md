# Durable Actors on GCP

Run Durable Actors on GKE Sandbox with one Standard GCS bucket and PostgreSQL. Standard GCS is the default persistence mode. Enable GCS Rapid when you need faster state writes.

Follow the [self-hosting guide](../../docs/self-hosting.md) for cluster prerequisites, IAM, credentials, installation, and Rapid configuration.

```yaml
publicUrl: https://actors.example.com
placement:
  zone: us-west4-a
storage:
  bucket: my-actor-state
serviceAccount:
  googleServiceAccount: actors@my-project.iam.gserviceaccount.com
ingress:
  enabled: true
  className: my-ingress
  tlsSecret: actors-tls
```

Use your installed ingress controller's class. The controller must support WebSockets; configure its connection timeouts through `ingress.annotations`. With ingress disabled, route your HTTPS endpoint to the chart's ClusterIP Service on port 7100.

Published chart packages pin three matching image digests: `images.controlPlane.digest`, `images.typescript.digest`, and `images.python.digest`. For source builds, supply all three from the same source revision, without the `sha256:` prefix. Each image also has its own `repository` setting.

The Dockerfile has `control-plane`, `typescript`, and `python` targets. The default target contains the Rust control plane. The TypeScript image adds Bun and the execution SDK; the Python image adds Python and its SDK. Releases publish `<version>-control-plane`, `<version>-typescript`, and `<version>-python` tags, each supporting amd64 and arm64. The controller selects the actor image from the compiled artifact and keeps warm pools separate by image.

When upgrading from the shared image configuration, replace `image.repository` and `image.digest` with the three `images` entries. Direct control-plane deployments must replace `DURABLE_ACTORS_RUNTIME_IMAGE` with `DURABLE_ACTORS_TYPESCRIPT_IMAGE` and `DURABLE_ACTORS_PYTHON_IMAGE`. Redeploy existing actor bundles to replace their stored image references.

## Defaults

- One controller handles API requests and WebSockets.
- Actor pods start on demand: `actors.warm: 0`.
- Warm pools refill every second (`actors.refillIntervalMs`), starting up to 32 spares at once across controllers (`actors.maxStarting`). Each controller deletes finished pods every second (`actors.podReapIntervalMs`, `actors.reapConcurrency`) and retired spares 64 at a time (`actors.retireConcurrency`).
- The controller checks for due alarms every 100 milliseconds; configure `alarms.pollIntervalMs` to change the cadence.
- Organization activation limits default to 500 starting/running hosts, 50 starts per second, and a burst of 100, shared by all of an organization's projects. Operators configure `organizationLimits.enabled`, `organizationLimits.maxActiveActors`, `organizationLimits.actorStartsPerSecond`, and `organizationLimits.actorStartBurst`. Configured Redis shares enforcement across replicas; a single controller without Redis uses memory. See [organization overrides](../../docs/reference/configuration.md#organization-actor-limits) for manual PostgreSQL overrides and missing-stop handling.
- Each actor requests and is limited to 500 millicores and 256 MiB unless its deployment overrides resources.
- The controller requests 250 millicores and 512 MiB, with a 1 GiB memory limit. Measure and adjust `resources` for your workload.
- The sandbox namespace defaults to `<release-namespace>-<release-name>`; use one unique sandbox namespace per installation.
- gVisor, separate sandbox credentials, RBAC, and sandbox NetworkPolicy are included.

A single controller can interrupt service during replacement; clients must reconnect WebSockets. Increase `replicaCount` for controller redundancy; more than one controller requires Redis (`redis.urlSecretKey`). Increase `actors.warm` to reduce cold starts. The warm count is per image/region and supports 0–256. To also keep spares for larger actors, set `actors.tiers` instead: each tier lists its requests, limits and its own `warm` count, all required, and an actor starts on a spare only when its requests and limits equal a tier. An actor that sets only `memoryMiB: 512` keeps the default CPU and CPU limit, so with the chart defaults its tier is `{cpuMillis: 250, cpuLimitMillis: null, memoryMiB: 512, memoryLimitMiB: 512, warm: 1}`. Tiers share the 256-spare budget. It does not cap active actors. Node autoscaling and quotas must accommodate your active workload.

`actors.podAnnotations` adds annotations to every sandbox pod. For example, with the Datadog Agent collecting container logs, this ships only the platform's JSON logs and leaves out actors' console output:

```yaml
actors:
  podAnnotations:
    ad.datadoghq.com/runtime.logs: '[{"source":"durable-actors","service":"durable-actors","log_processing_rules":[{"type":"include_at_match","name":"platform_logs","pattern":"\"target\":\"(durable_actors|terse_)"}]}]'
```

The pool manager logs `spare_pool_status` once a minute for each pool, with its unexpired `ready` and `starting` spares against its `idle_target`. Its `pool` field is the same ID as the spare pods' `terse.ai/spare-pool` label, and each `actor_host_provisioning` event that started without a spare says why in `spare_miss`: `no_snapshot`, `no_tier` or `exhausted`.

## Rapid writes

Add one or two precreated Rapid buckets in distinct supported zones. The Standard bucket continues to store ownership, code, and each actor's bases: whole SQLite files the node cache uploads, with `nodeCache.googleServiceAccount`, as an actor's changes outgrow its last base. The node cache also rebuilds cold actors' databases in their slots, so Rapid requires `nodeCache.enabled` and `nodeCache.sqliteSlots.enabled`. The pool manager deletes changes a base covers after `historySweeper.minAgeHours` (720).

```yaml
storage:
  bucket: my-actor-state
  mode: rapid
  rapid:
    buckets:
      - {bucket: my-actor-rapid-a, zone: us-west4-a}
      - {bucket: my-actor-rapid-b, zone: us-west4-b}
```

Set `storage.rapid.placement: nearest` with one bucket in each of two regions to write each actor's log only in the zone that opens first from its host.

Every configured copy must durably flush before a Rapid write is acknowledged. With one zone, changes since an actor's last base are unavailable while that zone is down. Mode and bucket identities are fixed for existing actor ownership records; choose Rapid before creating actors in that installation. An existing installation needs a planned data migration, not a values-only mode change.

## AWS

The chart also runs on EKS with S3. `presets/aws.yaml` sets what differs from GKE: S3 storage with ownership and Rapid log manifests in PostgreSQL, the label and RuntimeClass of the gVisor (`runsc`) actor nodes, and IPv4-only egress. `presets/gcp.yaml` restates the GKE defaults. Layer a preset under your own values, which name the zone, the bucket and the actor role:

```yaml
placement:
  zone: us-west-2a
storage:
  bucket: my-actor-state
  aws:
    region: us-west-2
    actorRoleArn: arn:aws:iam::123456789012:role/durable-actors-actor
```

```sh
helm upgrade --install actors "https://github.com/TerseAI/durable-actors/releases/download/v${VERSION}/durable-actors-${VERSION}.tgz" \
  --namespace actors --wait --timeout 10m \
  --values "https://raw.githubusercontent.com/TerseAI/durable-actors/v${VERSION}/charts/durable-actors/presets/aws.yaml" \
  --values actors-values.yaml
```

EKS node images do not include gVisor: install `runsc` and `containerd-shim-runsc-v1` on the actor nodes and register the `runsc` runtime handler in containerd. Label and taint the actor nodes `terse.ai/sandbox-runtime=gvisor`, and create their RuntimeClass. A class not named `gvisor` makes sandbox pods carry gVisor's volume annotations:

```yaml
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata: {name: durable-actors-gvisor}
handler: runsc
scheduling:
  nodeSelector: {terse.ai/sandbox-runtime: gvisor}
  tolerations: [{key: terse.ai/sandbox-runtime, operator: Equal, value: gvisor, effect: NoSchedule}]
```

- Give the controller's service account (`<release>-durable-actors`) an EKS Pod Identity association to a role that reads, writes, lists and deletes in the bucket and may assume `storage.aws.actorRoleArn`. That role's permissions are the most any actor gets: each host's session is narrowed to its actor's state and its deployment's code. Associate no role with the sandbox namespace's `sandbox` service account.
- Require IMDSv2 with a hop limit of 1 on actor nodes, and enforce NetworkPolicy, for example with the VPC CNI's `enableNetworkPolicy`. On an IPv6 cluster, set `networkPolicy.ipFamilies: [IPv6]`.
- Add a lifecycle rule that aborts incomplete multipart uploads.

For Rapid writes, list one or two S3 Express One Zone directory buckets, named for their zone IDs, in `storage.rapid.buckets`, for example `{bucket: my-actor-logs--usw2-az1--x-s3, zone: usw2-az1}`. The controller role also needs `s3express:CreateSession` on them; hosts never get Express credentials and write through URLs the controller signs for each log object. The node cache's service account (`<release>-durable-actors-node-cache`) needs a Pod Identity association that reads and writes the bucket, for bases. Add no lifecycle rule that deletes log objects: a log can hold changes no base covers yet. The pool manager's history sweep deletes the logs and bases that newer bases cover, as on GCS.

## Actor ownership

The control plane claims each actor before it assigns a host, and hosts renew and release their 60-second leases through it. `storage.ownership` chooses where those records live: `bucket` (default) keeps one object per actor in the Standard bucket, and `postgres` keeps them in the `actor_ownership` table.

To move a running installation from `bucket` to `postgres`, roll out `bucket-to-postgres` first. It reads PostgreSQL before the bucket and moves each actor's record the next time it changes, replacing the bucket object with a marker that earlier releases cannot claim. A background backfill, run by one control plane at a time, moves the rest and logs `ownership_backfill` with the number still `remaining`, which counts live leases and records it could not read (`unreadable`). Once every control plane runs `bucket-to-postgres`, wait for a backfill pass that started after that to report `remaining` 0, then roll out `postgres`.

## Rapid log manifests

In Rapid mode each log segment has a manifest that names its replicas, and restores find an epoch's segments through them. Hosts publish and list manifests through the control plane. `storage.manifests` chooses where they live: `bucket` (default) keeps one object per segment in the archive bucket, and `postgres` keeps them in the `log_manifests` table.

To move a running installation from `bucket` to `postgres`, roll out `bucket-to-postgres` first. It writes new manifests to both stores, so control planes still in `bucket` mode find them during the rollout, and reads both. A background backfill, run by one control plane at a time every 10 minutes, copies archive manifests into PostgreSQL and logs `manifest_backfill` with the number still `remaining`. Once every control plane and host runs `bucket-to-postgres`, wait for a backfill pass that started after that to report `remaining` 0, then roll out `postgres`. The move is one-way: `postgres` writes manifests only to PostgreSQL, so do not return to `bucket` afterwards. The history sweep deletes a segment's row together with its replicas. Epochs whose archive holds batches, markers or indexes from before SQLite bases are still listed in the archive.

## Advanced settings

`credentialsSecret` defaults to `actors-credentials`; it must contain `postgres-url`, `api-key`, and `jwt-signing-key`. An optional `invoke-api-key` entry sets `DURABLE_ACTORS_INVOKE_API_KEY`, a long-lived key limited to actor invocation, discovery, and WebSocket URLs; the controller does not start if it equals `api-key`. For Redis, add the keys named by `redis.urlSecretKey` and, optionally, `redis.caSecretKey`. `nodeSelector` places controllers on ordinary nodes. `networkPolicy.dnsCidrs` permits specific host-networked or link-local DNS endpoints, for example a NodeLocal DNS `/32`. Add only the address your cluster uses.

See [values.yaml](values.yaml) for the full values reference and [values.schema.json](values.schema.json) for validation. No database, bucket, ingress controller, DNS record, or certificate is provisioned by this chart.

## ClickHouse analytics

To serve actor inventory and request analytics from ClickHouse, add these values with your database connection details:

```yaml
analytics:
  backend: clickhouse
  clickhouse:
    url: https://clickhouse.example.com:8443
    database: actors
    user: actors
    passwordSecretKey: clickhouse-password
```

Store `clickhouse-password` in `credentialsSecret`. Precreate the database and grant the application user SELECT, INSERT, CREATE TABLE, CREATE VIEW, and ALTER TABLE privileges. The control plane creates the lifecycle tables and materialized view. Actor hosts only report to the control plane and need no ClickHouse credentials.

For an existing installation, first deploy lifecycle-capable control planes, then upgrade the TypeScript/Python images and redeploy actor bundles so new hosts report. Enable `analytics.backend: clickhouse` after that rollout. Installations already using ClickHouse switch inventory readers on upgrade; old hosts do not appear until an upgraded activation reports. Historical inventory is not backfilled.

PostgreSQL remains required for control-plane bookkeeping and deployment metadata. The default `analytics.backend: none` reads inventory from an in-memory lifecycle cache on each control-plane replica; it resets on restart and is not shared across replicas. All modes use lifecycle reports for inventory without GCS scans. See [host lifecycle reports](../../docs/reference/configuration.md#host-lifecycle-reports) for freshness and retention behavior.

## Request spans and actor logs

Hosts export request spans and actor console output to an OpenTelemetry Collector, which writes them to ClickHouse and publishes them to Redis for live views. Enable it with ClickHouse analytics and Redis:

```yaml
telemetry:
  collector:
    enabled: true
```

The collector accepts only host tokens and replaces any tenant attributes with the token's verified project, actor, host, and session. It fetches the verifying keys from `/.well-known/openid-configuration` at `publicUrl` and checks each token's signature and audience but not its issuer, so the control plane keeps its token issuer and tokens held by running sandboxes stay valid. Sandboxes reach it on port 4317, and sandboxes outside the cluster use the ingress. The control plane creates `otel_traces` and `otel_logs`, and the collector inserts into them with the same ClickHouse user.

The control plane reports lifecycle reports, WebSocket connections and deployments the same way. Set `telemetry.collector.platform.issuer` to your cluster's service-account token issuer (`https://container.googleapis.com/v1/projects/PROJECT/locations/LOCATION/clusters/CLUSTER` on GKE). The collector then accepts these events on port 4319, which sandboxes cannot reach, writes them to `platform_events`, and publishes them for the dashboard's live updates. Without it, ClickHouse receives no lifecycle reports, so the dashboard lists no actors, open connections or deployed actor classes.

With the platform issuer set, `telemetry.nodeCollector.enabled: true` runs a collector on each gVisor sandbox node. It reads the CPU and working set of each sandbox's runtime container from the node's kubelet every 5 seconds, which leaves out gVisor's own usage, using a ClusterRole that grants only `get` on `nodes/stats`, and sends them over OTLP/HTTP on port 4320, which sandboxes cannot reach. The collector writes them to `sandbox_usage` and publishes each sample to the project of the actor its pod was claimed for.

## Usage publishing

To publish actor activation usage, set an existing Pub/Sub topic:

```yaml
usage:
  topic: projects/my-project/topics/actor-usage
```

Grant the control plane's Google service account `roles/pubsub.publisher` on that topic. Hosts use the existing lifecycle reporting path and need no Pub/Sub credentials. Publishing works with either analytics backend and is disabled when `usage.topic` is empty. Consumers must handle duplicates and out-of-order delivery; see the [usage event contract](../../docs/reference/configuration.md#usage-events) for aggregation and delivery limitations.

Missing-stop reconciliation uses the configured Redis to coordinate estimated usage ends and later corrections across controllers. Configure Redis persistence for restart recovery. Consumers must accept higher revisions that correct or reopen an estimated interval; estimates do not change ownership or dashboard status.

## Event publishing

To publish platform events, such as sandbox kills, for another service, set an existing Pub/Sub topic:

```yaml
events:
  topic: projects/my-project/topics/actor-events
```

Grant the control plane's Google service account `roles/pubsub.publisher` on that topic. See the [event contract](../../docs/reference/configuration.md#published-events).
