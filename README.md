# Kafka Backup Operator

[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.89%2B-orange.svg)](https://www.rust-lang.org/)
[![Kubernetes](https://img.shields.io/badge/kubernetes-1.26%2B-326CE5.svg)](https://kubernetes.io/)
[![Sponsor](https://img.shields.io/badge/Sponsor-EA4AAA?logo=githubsponsors&logoColor=white)](https://github.com/sponsors/osodevops)

A Kubernetes operator for automated Kafka backup and disaster recovery. Built with Rust using [kube-rs](https://kube.rs/) for high performance and reliability.

**Latest release: v1.9.1** (embeds `kafka-backup-core` v0.30.2). See [Upgrade Notes](#upgrade-notes).

## Sponsorship

kafka-backup-operator is free and open source. If your company relies on it, please consider [sponsoring it through GitHub Sponsors](https://github.com/sponsors/osodevops). Sponsorship pays for testing against new Kafka versions and distributions, release engineering, security fixes and documentation.

Need support, an SLA or Enterprise features? See [Kafka Backup Enterprise](https://enterprise.kafkabackup.com).

## Features

- **Scheduled Backups** - Cron-based automatic backups for point-in-time backup runs
- **Point-in-Time Recovery (PITR)** - Restore data to any specific timestamp
- **Multi-Cloud Storage** - Support for PVC, S3, Azure Blob Storage, and GCS
- **Azure Workload Identity** - Secure, secretless authentication for Azure
- **Compression** - LZ4 and Zstd compression support with configurable levels
- **Checkpointing** - Resumable backups that survive pod restarts
- **Rate Limiting** - Control backup/restore throughput to minimize cluster impact
- **Circuit Breaker** - Kafka failure tracking with tunable thresholds (advisory)
- **Topic Mapping** - Restore to different topic names or partitions
- **Consumer Offset Management** - Reset and rollback consumer group offsets
- **Validation Evidence** - Validate backups and generate compliance evidence reports
- **Prometheus Metrics** - Full observability with built-in metrics endpoint

## Quick Start

### Prerequisites

- Kubernetes cluster (1.26+)
- Helm 3.x
- A running Kafka cluster

### Installation

```bash
# Add the OSO DevOps Helm repository
helm repo add oso https://osodevops.github.io/helm-charts/
helm repo update

# Install the operator
helm install kafka-backup-operator oso/kafka-backup-operator \
  --namespace kafka-backup-system \
  --create-namespace
```

### Create Your First Backup

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaBackup
metadata:
  name: my-backup
  namespace: kafka
spec:
  kafkaCluster:
    bootstrapServers:
      - kafka-bootstrap:9092
  topics:
    - orders
    - events
  storage:
    storageType: pvc
    pvc:
      claimName: kafka-backups
  schedule: "0 0 */6 * * * *"  # Every 6 hours
  stopAtCurrentOffsets: true
  compression: zstd
```

```bash
kubectl apply -f backup.yaml
```

## Custom Resource Definitions

The operator provides five CRDs for managing Kafka backup and restore operations:

| CRD | Short Name | Description |
| ----- | ------------ | ------------- |
| `KafkaBackup` | `kb` | Define backup schedules and configurations |
| `KafkaRestore` | `kr` | Trigger restore operations from backups |
| `KafkaOffsetReset` | `kor` | Reset consumer group offsets |
| `KafkaOffsetRollback` | `korb` | Rollback offsets after failed restores |
| `KafkaBackupValidation` | `kbv` | Validate backups and produce evidence reports |

## Upgrade Notes

### 1.9.3

Each failed resource is logged once at `ERROR` as
`Resource status set to Failed`, with `kind`, `namespace`, `name`, `reason`
and `condition_message`. This replaces the per-kind messages (`Backup failed`,
`Restore failed`, `Validation failed`, `Offset reset failed`,
`Offset rollback failed`) and the `WARN` lines for rejected specs and
interrupted runs: update any log-based alert that matches those. No CRD change.

```bash
kubectl -n kafka-backup-system logs deployment/kafka-backup-operator \
  | grep 'Resource status set to Failed'
```

### 1.9.2

Refreshes the Kubernetes client, schema generator and runtime dependencies, and
uses `serde-saphyr` to generate CRD YAML. Core `0.30.3` patches the bundled
SQLite and ZIP dependencies; existing checkpoints and backup archives remain
compatible. **Apply the regenerated CRDs before upgrading the
operator**; Helm does not update existing CRDs:

```bash
kubectl apply --server-side --field-manager=kafka-backup-operator-crds \
  --force-conflicts -f deploy/crds/all.yaml
```

This explicitly transfers CRD schema ownership from Helm to the named field
manager. Keep using that manager for subsequent CRD upgrades.

The schema generator now emits explicit nullability and numeric bounds. Existing
valid configurations retain their defaults, GCS authentication validation and
structured validation diagnostics. Build the container with its pinned Rust
1.100 base image and committed Cargo lockfile. See
[the local upgrade test](minikube/README.md#release-upgrade-and-rollback-test)
for the backwards compatibility and rollback checks.

Future-year cron schedules now start at their first matching UTC date. For
example, `0 0 0 * * * 2027` becomes due on January 1, 2027, even when created in
November 2026. Earlier versions could skip initial matching months and days.
The six/seven-field syntax is unchanged.

### 1.9.1

Uses core `0.30.2` to expose per-topic and per-partition message count diagnostics
in validation status, CLI output and JSON/PDF evidence (#117). **Apply the new
CRDs before upgrading** (Helm does not upgrade existing CRDs), then rerun
validation; older evidence reports are unchanged. Topic rows live under
`status.checkResults[].data.topic_counts` and are also included in the check's
readable message for `kubectl describe`.

```bash
kubectl get kbv <name> -o json | jq '.status.checkResults[] | select(.checkName == "MessageCountCheck") | .data.topic_counts'
```

Each row includes raw `manifest_count`, replay-selected `expected`, currently
visible `observed`, signed `delta` (observed minus expected), `delta_percentage`,
and `outcome`. A topic fails if any partition errors or exceeds `failThreshold`,
even when opposite deltas cancel in its total. A failed scan has an unknown
count (`null`), not zero; `counts_complete: false` marks partial aggregate totals.
The partition rows retain errors, archive bounds, captured target start and
exclusive end, the offset reached, and last reported high watermark/LSO. A
percentage is undefined when expected is zero and the delta is nonzero.

The observed count scans `read_committed` application records on the cluster
configured in **the validation's** `kafkaCluster`. Pointing it at a live source
compares the archive with its current contents: compaction, retention,
transaction visibility or new writes may cause differences. Offset range parity
does not imply record count parity. Each partition captures its own scan end;
there is no atomic snapshot across topics. Use a quiet completed restore for
parity checks. Diagnostics identify failures; they do not prove the cause of
the reported shortfall or verify record content equality.

### 1.9.0

GCS storage can opt in to Application Default Credentials with `useWorkloadIdentity: true`. The API and operator reject missing or conflicting authentication choices. Apply the updated CRDs before upgrading the operator; Helm does not upgrade installed CRDs. Existing Secret-based configurations keep using their JSON keys. See [GKE setup and migration](docs/gcs-workload-identity.md).

### 1.8.2

Uses `kafka-backup-core` `v0.30.1` (from `v0.28.1`). A `KafkaRestore` that
creates its topics no longer fails with `ListOffsets error ... code 3` on
clusters that list a new topic before every partition is served, such as
Confluent Cloud. CRD schemas are unchanged and existing archives remain
readable. Core 0.29 and 0.30 add OAuth (SASL/OAUTHBEARER) and Schema Registry
and Apicurio Registry backup and restore; the operator's CRDs do not expose
them yet, so use the `kafka-backup` CLI for those.

### 1.8.1

Uses `kafka-backup-core` `v0.28.1`. `KafkaBackupValidation` message counts now
scan visible target records instead of subtracting Kafka offsets, which can
include compaction holes and transaction markers (#114). The validation
principal needs Kafka `READ` permission on the selected topics. Allow time and
network capacity for their partitions. Expected archive counts also apply replay's
overlap and PITR rules. Existing archives remain readable.

A validation without `spec.schedule` runs on creation or spec changes only;
`suspend: false` does not enable recurring checks. See
[Recurring backup validation](#recurring-backup-validation) for an explicit
schedule example (#115). CRD changes in this release are descriptions only.

### 1.8.0

Uses `kafka-backup-core` `v0.28.0` to retry empty Fetch responses below the captured backup end. `spec.emptyFetchRetrySecs` defaults to 30 seconds (range 0–3600; zero fails immediately), and `spec.kafkaCluster.connection.fetchMaxWaitMs` defaults to 500 ms (range 0–30000). The no-progress budget includes backoff and subsequent requests and resets on offset progress. Expiry fails the backup while retaining its durable prefix. With KIP-1018 Kafka remote reads use broker `remote.fetch.max.wait.ms` independently of the client wait.

**Upgrade the CRDs before the operator** so Kubernetes preserves and validates these settings. For Helm, apply the release's [`crds.yaml`](https://github.com/osodevops/kafka-backup-operator/releases/download/v1.8.0/crds.yaml) bundle explicitly; Helm does not upgrade existing CRDs automatically.

### 1.7.1

Uses `kafka-backup-core` `v0.27.3`. Restore logs report key plus value payload bytes, throughput and segments read, including for repartitioned restores. CRD schemas are unchanged.

### 1.7.0

Uses `kafka-backup-core` `v0.27.0`. The CRD changes only in field descriptions.

- `KafkaBackup.spec.rateLimiting.recordsPerSec` and `bytesPerSec` now throttle backups (they were ignored)
  ([#81](https://github.com/osodevops/kafka-backup-operator/issues/81)). Each is the backup's total rate across all
  partitions; `0` means unlimited. Backups that set them will run at that rate after the upgrade.

### 1.6.5

CRD schemas are unchanged.

- A backup, restore, validation, offset reset or rollback that was running when the operator restarted is now
  `Failed` with reason `Interrupted` instead of `Running` for ever
  ([#98](https://github.com/osodevops/kafka-backup-operator/issues/98)). It is not resumed; change the spec to run
  it again. Scheduled backups and validations run again at their next tick.

### 1.6.4

CRD schemas are unchanged.

- A run killed mid-way no longer leaves a read-only TLS `client.key` that makes every later run fail with
  "Permission denied" ([#99](https://github.com/osodevops/kafka-backup-operator/issues/99)). TLS files now live in
  `/tmp/kafka-backup-tls/<kind>/<namespace>/<name>`, are replaced on every run, and are cleared when the operator starts.

### 1.6.3

CRD schemas are unchanged.

- Scheduled `KafkaBackupValidation`s run on their schedule; earlier releases ran them once, at creation
  or spec change, and never again. Each run writes its own evidence report, and
  `status.nextScheduledValidation` shows the next run.
- Setting `suspend: true` no longer triggers a final run.

### 1.6.2

The `KafkaBackupValidation` CRD gains status fields; apply the updated CRDs before upgrading
(`kubectl apply --server-side -f deploy/crds/all.yaml`).

- `KafkaBackupValidation` writes the evidence reports `spec.evidence` asks for (JSON, PDF, signature
  envelope) to `spec.evidence.storage`, or to the backup's storage when unset, under
  `evidence-reports/<reportId>/<yyyy>/<mm>/` ([#93](https://github.com/osodevops/kafka-backup-operator/issues/93)).
  Earlier releases accepted the configuration and wrote nothing. Status reports `evidenceReportId`,
  `evidenceReportPath` (JSON), `evidencePdfPath`, `evidenceSignaturePath`, `evidenceReportSha256` and
  `evidenceReportSigned`; a run whose evidence cannot be stored fails with reason `EvidenceEmissionFailed`.
- Signing keys must be PKCS#8 (`-----BEGIN PRIVATE KEY-----`). Convert a SEC1 key
  (`-----BEGIN EC PRIVATE KEY-----`) with `openssl pkcs8 -topk8 -nocrypt -in key.pem -out key.p8.pem`.
- `spec.notifications` (Slack, PagerDuty) are now sent.
- `evidence.formats` accepts `json` and `pdf` only; anything else fails validation.

### 1.6.1

Uses `kafka-backup-core` `v0.26.1`. CRD schemas are unchanged.

- Restores over TLS no longer stall on 60-second response timeouts when the connection is momentarily
  full ([kafka-backup#242](https://github.com/osodevops/kafka-backup/issues/242)).
- The offset mapping report of a restore with offset recovery is streamed to disk as compact JSON and
  replaced atomically instead of being built in memory, which OOM-killed large restores
  ([kafka-backup#244](https://github.com/osodevops/kafka-backup/issues/244)). `KafkaOffsetReset`
  `from-mapping` reads it without loading the whole file first, and still reads reports written by
  earlier releases.

### 1.6.0

Uses `kafka-backup-core` `v0.26.0`. The CRD schemas change (new `kafkaCluster.connection.produceApiVersion`
on every resource): apply the updated CRDs before upgrading (`kubectl apply --server-side -f deploy/crds/all.yaml`;
Helm does not upgrade CRDs).

- `kafkaCluster.connection.produceApiVersion` (7 or 8, unset: 8) sets the Produce API version the
  operator sends. Only Produce requests follow it, so it matters for `KafkaRestore`; the other resources
  accept and ignore it. The client does not negotiate API versions yet, so set it for a target broker
  whose maximum is lower: Redpanda advertises Produce 0..7 and drops the connection on 8, so every topic
  of the restore fails with `early eof` (the restore error now says so and names the setting). Versions
  below 7 are rejected: every batch the client produces is zstd-compressed, which brokers accept from
  Produce version 7.

### 1.5.0

Uses `kafka-backup-core` `v0.25.2`. The `KafkaBackup` CRD schema changes: apply the updated CRDs before
upgrading (`kubectl apply --server-side -f deploy/crds/all.yaml`; Helm does not upgrade CRDs).

- `KafkaBackup.spec.excludeTopics` leaves topics out of a backup, by name or glob (`*`, `?`). A topic is
  backed up when it matches an entry of `topics` and no entry of `excludeTopics`, so `topics: ["*"]` with
  an exclude list backs up every topic created later unless it is excluded. Validation rejects a blank
  entry and a list that cancels every entry of `topics`. A literal `topics` entry that is also excluded is
  not checked against the cluster (it cannot fail the backup as "topic not found").

### 1.4.6

- A `KafkaBackup` with `checkpoint.enabled: true` and `continuous: false` now writes every run into
  one backup set named after the resource and resumes from the checkpoint the previous run stored, so
  scheduled runs are incremental as documented. Before, each run used a new `{name}-{YYYYMMDD-HHMMSS}`
  backup ID, never found the previous checkpoint, and backed up the whole topic again
  ([#94](https://github.com/osodevops/kafka-backup-operator/issues/94)). `status.backupId` is the
  resource name and `status.resumable` is `true` for such backups. Backup sets written by earlier
  releases stay where they are and age out under `retention`. Backups without a `checkpoint` block
  (or with `enabled: false`) and continuous backups keep a timestamped backup set per run.

### 1.4.2

Uses `kafka-backup-core` `v0.23.3`. CRD schemas are unchanged.

- `KafkaOffsetReset` and `KafkaOffsetRollback` work on multi-broker clusters where the bootstrap broker
  is not the consumer group's coordinator ([kafka-backup#224](https://github.com/osodevops/kafka-backup/issues/224)).
  Before, such groups read as having no committed offsets (`No-op: offsets already at target`), and
  `from-mapping` resets and rollbacks committed nothing while reporting success.
- A reset whose commit the broker rejects now fails that group, and a rollback with failed groups ends
  in `Failed` instead of `Completed`.
- `to-earliest` / `to-latest` / `to-timestamp` look offsets up on each partition's leader instead of the
  bootstrap broker, which failed with `NOT_LEADER_OR_FOLLOWER` for partitions it does not lead.

### 1.4.1

Uses `kafka-backup-core` `v0.23.1`. CRD schemas are unchanged (descriptions only).

- A `KafkaRestore` with `topicMapping` and `offsetReset.consumerGroups` now resets the groups on the
  restored topic. Previously Phase 3 logged `No target offset mapping for <group>:<topic>:<p> - skipping`
  and reset nothing, because the group's commits name the source topic while the offset mapping is keyed
  by the restored one ([kafka-backup#214](https://github.com/osodevops/kafka-backup/issues/214)).
- `KafkaOffsetReset` with `resetStrategy: from-mapping` and `offsetMappingRef.restoreName` translates the
  group's commits through that restore's `topicMapping` / `partitionMapping` the same way (it failed with
  `No target offsets found in mapping` before), and waits in `Pending` while the referenced restore is
  missing or still running instead of failing — so both resources can be applied together.
- Commits already on a restored topic, and topics restored with `repartitioning`, are left unchanged.
- `KafkaRestore.spec.rollback` is now documented as not implemented: it never took a snapshot or rolled
  back. `KafkaOffsetReset.spec.snapshotBeforeReset` takes a snapshot and records `status.snapshotId`, but
  the snapshot is not saved, so `KafkaOffsetRollback` cannot use it. Don't rely on either as a safety net.
- `KafkaOffsetReset` with `topics:` and `to-earliest` / `to-latest` / `to-offset` / `to-timestamp` now
  resets those topics. Before, the topic-filtered fetch returned no offsets and the reset reported
  `No-op: offsets already at target` without changing anything.

### 1.4.0

Uses `kafka-backup-core` `v0.23.0` (from `v0.19.2`). Apply the updated CRDs before upgrading
(`kubectl apply --server-side -f deploy/crds/all.yaml`; Helm does not upgrade CRDs).

- `KafkaBackup.spec.onMissingTopic: fail | warn` (default `fail`, unchanged behaviour). With `warn`, a
  literal topic that does not exist is skipped, recorded in the manifest's `missing_topics` and reported
  by the `kafka_backup_missing_topics` gauge; the rest of the topics are backed up.
- `KafkaRestore.spec.headerPreflight: auto | full | skip` (default `auto`). A restore that recovers
  consumer offsets (`offsetReset` with a non-manual strategy, or `autoConsumerGroups`) now scans the
  backup for the `x-original-offset` / `x-original-timestamp` headers first and **fails before creating
  topics or producing records** if coverage is incomplete — e.g. a backup taken with
  `includeOffsetHeaders: false`, `autoConsumerGroups` without a consumer-group snapshot, or an
  `offsetReset` with no `consumerGroups`. `skip` restores the previous behaviour (errors become warnings).
- `spec.circuitBreaker` on `KafkaBackup` and `KafkaRestore` now takes effect (it was ignored before).
  The breaker is advisory — it logs state changes and never blocks requests. `operationTimeoutMs` has
  no core counterpart and stays ignored.
- Backups capture topic-level config overrides (e.g. `retention.ms`) into the manifest, and restores
  apply them to topics they create; existing target topics are only checked for drift.
- `checkpoint.intervalSecs` keeps its effect — the manifest and offset database sync every
  `2 x intervalSecs` — but no longer sets core's deprecated `checkpoint_interval_secs`. The offset
  database stays at `{backup_id}/offsets.db` under the storage prefix, so resumable backups continue
  across the upgrade.
- Retention against S3 now addresses the bucket exactly as the backup does (honours `pathStyle`).

### 1.3.0

Uses `kafka-backup-core` `v0.19.2`.

- `KafkaRestore` now exposes `includeOriginalOffsetHeader` (default `true`, unchanged behaviour) and
  `stripOffsetHeaders` (default `false`). Set `stripOffsetHeaders: true` and
  `includeOriginalOffsetHeader: false` for a restore whose records carry exactly the headers the
  source records had; `KafkaBackup.spec.includeOffsetHeaders` (default `true`) is what adds
  `x-original-offset` / `x-original-timestamp` to every archived record in the first place.

### 1.2.2

Uses `kafka-backup-core` `v0.19.0`.

- A record header whose value is null is now archived and restored as null instead of an empty value
  ([kafka-backup#155](https://github.com/osodevops/kafka-backup/issues/155)). Archives taken by earlier
  operator versions store such headers as empty and must be re-taken where the distinction matters.

### 1.0.0

This release aligns the operator CRDs and adapters with `kafka-backup-core` `v0.12.0`.

- `checkpoint.enabled` no longer makes a `KafkaBackup` run continuously. Set `continuous: true` explicitly for streaming backups.
- Scheduled point-in-time backups should set `stopAtCurrentOffsets: true` so the backup exits after it reaches the high watermarks captured at start.
- `KafkaBackup` can now snapshot consumer group offsets with `consumerGroupSnapshot: true`; `KafkaRestore` can load those snapshots with `autoConsumerGroups: true`.
- `KafkaRestore` now exposes `repartitioning`, `produceAcks`, `produceTimeoutMs`, and `purgeTopics`.
- S3-compatible endpoints can use `storage.s3.pathStyle` and `storage.s3.allowHttp`; `allowHttp` logs a warning because it may enable plaintext object storage traffic.
- `kafkaCluster.connection.connectionsPerBroker` can be tuned on backup, restore, validation, offset reset, and offset rollback resources.
- Azure storage authentication validation now accepts the adapter-supported methods: workload identity, service principal, SAS token, account key, or default credential fallback.

## Configuration Examples

### Backup to Azure Blob Storage (with Workload Identity)

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaBackup
metadata:
  name: production-backup
spec:
  kafkaCluster:
    bootstrapServers:
      - kafka-bootstrap:9092
    securityProtocol: SASL_SSL
    tlsSecret:
      name: kafka-tls
    saslSecret:
      name: kafka-sasl
      mechanism: SCRAM-SHA-512
  topics:
    - orders
    - inventory
    - events
  excludeTopics: []            # names or globs to leave out; `topics: ["*"]` + excludeTopics is the deny-list form
  storage:
    storageType: azure
    azure:
      container: kafka-backups
      accountName: mystorageaccount
      prefix: production
      useWorkloadIdentity: true
  schedule: "0 0 2 * * * *"  # Daily at 2 AM
  compression: zstd
  compressionLevel: 3
  stopAtCurrentOffsets: true
  includeOffsetHeaders: true   # default; adds x-original-offset / x-original-timestamp to every archived record
  sourceClusterId: production
  consumerGroupSnapshot: true
  onMissingTopic: fail         # default; `warn` skips topics absent from the cluster and backs up the rest
  checkpoint:
    enabled: true              # each run resumes the "production-backup" set: incremental
    intervalSecs: 30           # manifest + offset database sync every 2 x intervalSecs
```

### Backup to S3

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaBackup
metadata:
  name: s3-backup
spec:
  kafkaCluster:
    bootstrapServers:
      - kafka:9092
  topics:
    - my-topic
  storage:
    storageType: s3
    s3:
      bucket: my-kafka-backups
      region: eu-west-1
      endpoint: http://minio.storage.svc.cluster.local:9000
      pathStyle: true
      allowHttp: true
      prefix: backups
      credentialsSecret:
        name: aws-credentials
        accessKeyIdKey: AWS_ACCESS_KEY_ID
        secretAccessKeyKey: AWS_SECRET_ACCESS_KEY
  schedule: "0 0 */4 * * * *"
```

### Backup to Google Cloud Storage (GKE Workload Identity)

Leave `credentialsSecret` unset and set `useWorkloadIdentity: true`. The operator pod then uses [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials): on GKE that is the GCP service account bound to the operator's Kubernetes service account. No JSON key is stored in the cluster.

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaBackup
metadata:
  name: gcs-backup
spec:
  kafkaCluster:
    bootstrapServers:
      - kafka:9092
  topics:
    - orders
  storage:
    storageType: gcs
    gcs:
      bucket: my-kafka-backups
      prefix: production
      useWorkloadIdentity: true
  schedule: "0 0 2 * * *"
  stopAtCurrentOffsets: true
```

Annotate the operator ServiceAccount (Helm: `serviceAccount.annotations`):

```yaml
iam.gke.io/gcp-service-account: kafka-backup@PROJECT_ID.iam.gserviceaccount.com
```

`credentialsSecret` remains required when `useWorkloadIdentity` is false. Setting both is rejected. See [docs/gcs-workload-identity.md](docs/gcs-workload-identity.md).

### Kafka broker OAuth/OIDC

All `KafkaBackup`, `KafkaRestore`, `KafkaBackupValidation`, `KafkaOffsetReset`, and
`KafkaOffsetRollback` resources use the same broker OAuth configuration:

```yaml
spec:
  kafkaCluster:
    bootstrapServers: ["broker.example.com:9092"]
    securityProtocol: SASL_SSL
    oauth:
      provider: broker-oidc
      extensions:
        logicalCluster: lkc-example
        identityPoolId: pool-example
  schemaRegistry:
    url: https://schema-registry.example.com
    auth:
      type: oauth
      provider: schema-registry-oidc
  oauth:
    providers:
      broker-oidc:
        type: oidc_client_credentials
        tokenEndpointUrl: https://identity.example.com/oauth2/token
        clientIdFilePath: /etc/kafka-backup-operator/registry/data/oidc-client-id
        clientSecretFilePath: /etc/kafka-backup-operator/registry/data/oidc-client-secret
      schema-registry-oidc:
        type: azure_workload_identity
        scope: api://<api app id>/.default
        clientId: <Azure application client ID>
        tokenFile: /etc/kafka-backup-operator/registry/data/azure-token
```

The `schemaRegistry` block in this example is available on `KafkaBackup` and
`KafkaRestore` only; the broker OAuth settings apply to all five resource kinds.

For non-OAuth broker authentication, omit `spec.kafkaCluster.oauth`.
`SASL_SSL` selects OAuth only when a binding is supplied. `OAUTHBEARER` is a
case-insensitive TLS-only alias for `SASL_SSL` and requires the binding. Do not
combine broker OAuth with `saslSecret` or a plaintext protocol. The extensions
are optional. With broker OAuth, TLS uses public trust roots unless a custom CA
is supplied through `caSecret` or `tlsSecret`.

Define named providers under `spec.oauth.providers`, with an explicit `type`
and the fields for that provider:

| Provider type | Configuration |
| --- | --- |
| `oidc_client_credentials` | Exactly one of `tokenEndpointUrl` or `issuer`, plus `clientIdFilePath` and `clientSecretFilePath`. Optional `clientAuth` (`basic`, the default, or `post`), `scope`, `audience`, `extraParams`, `caCert`, and `allowInsecureHttp`. |
| `azure_managed_identity` | `resource` or `scope`; optional literal `clientId` for a user-assigned identity and `endpoint` to override IMDS. Omitting `clientId` selects the system-assigned identity. |
| `azure_workload_identity` | `scope`; optional literal `tenantId`, literal `clientId`, `tokenFile`, and `authorityHost`. Omitted values use `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_FEDERATED_TOKEN_FILE`, and `AZURE_AUTHORITY_HOST` respectively; the authority otherwise defaults to `https://login.microsoftonline.com/`. |
| `file` | `path` to an externally refreshed token file; optional `expiresAtFile` containing RFC 3339 or Unix expiry seconds. Without it, core uses the JWT `exp` claim when available. |
| `static` | A fixed `token`, for tests only. It never refreshes; do not use production tokens in CRDs. |

Azure `clientId` and `tenantId` are ID values, not file paths. `tokenFile` is the
mounted federated-token file. Explicit credential/token file paths must be
absolute paths inside the operator pod and are used without prefixing.
Only fields belonging to the selected provider type are accepted.

For `oidc_client_credentials`, use either `tokenEndpointUrl` or `issuer`.
Mount both OIDC credential files read-only and specify their full paths inside
the operator pod. The example directory is optional.
A backup or restore can select different providers for Kafka and Schema Registry,
or use the same provider name to share a token cache.
Only referenced providers are resolved. Credential paths are not restricted by
resource namespace. Grant resource write access only to principals trusted with
files readable by the operator, and restrict operator egress to approved brokers
and identity providers.

Optional `spec.oauth.cache` settings apply to the selected providers. Durations
are human-readable strings: `refresh_before_expiry` defaults to `5m`,
`clock_skew` to `30s`, and `min_refresh_interval` to `30s`.
`refresh_fraction` defaults to `0.8` and must be greater than `0` and less than
`1`. Tokens refresh at the earlier of that fraction of their lifetime or
`refresh_before_expiry` before expiry, subject to `min_refresh_interval`.

### Confluent Schema Registry

Apply the updated CRDs before using these fields (including when upgrading
with Helm, which does not upgrade existing CRDs automatically). Add a
`schemaRegistry` block under a `KafkaBackup` resource's `spec` to capture
schemas alongside the Kafka data:

> [!NOTE]
> For Confluent Cloud Schema Registry, the service account used by the operator
> for authentication must have at least
> [`DeveloperRead`](https://docs.confluent.io/cloud/current/security/access-control/rbac/predefined-rbac-roles.html#developerread)
> permissions over the `__GLOBAL` subject. This grants permissions to read the
> Schema Registries global compatibility settings. See the note under the
> [Confluent Cloud schema registry - Access control (RBAC)](https://docs.confluent.io/cloud/current/sr/schemas-manage.html#access-control-rbac-for-sr-ccloud)
> section table for more details.

```yaml
schemaRegistry:
  url: https://source-registry.example.com
  auth:
    type: basic
    usernameFilePath: /path/to/registry-username
    passwordFilePath: /path/to/registry-password
  connection:
    timeout_ms: 10000
  backupOptions:
    subjects: ["orders-*"]
    snapshotInterval: 15m
    failOnPartial: true
```

In the `KafkaRestore` resource, the `schemaRegistry` block points to the target
registry. This can differ from the schema registry configured by the backup
resource.

```yaml
schemaRegistry:
  url: https://target-registry.example.com
  auth:
    type: mtls
    client_cert: /path/to/registry-client-cert
    client_key: /path/to/registry-client-key
    ca_cert: /path/to/registry-ca-cert
  restoreOptions:
    strategy: into_existing
    rewriteIds: true
```

The operator validates the selected Kafka archive and required tracking headers
before changing the registry, then restores schemas before Kafka records. It
stops if either preflight or the registry restore fails. Either `spec.dryRun`
or an enabled registry's `restoreOptions.dryRun` makes the whole restore
validation-only; it does not preview or write to either service. Omitting
`schemaRegistry` or setting `enabled: false` leaves the registry out of the
operation.

Continuous backups take periodic snapshots and a final snapshot; one-shot backups
take a single snapshot. `backupOptions.snapshotInterval` accepts positive
human-readable durations such as `15m`, `1h 30m`, or `500ms` and defaults to `15m`.
With `failOnPartial: false` (default), registry snapshot failures are logged as
warnings and do not fail an otherwise successful Kafka backup. With
`failOnPartial: true`, a failed periodic snapshot promptly requests graceful
Kafka backup shutdown, and the backup is marked Failed after cleanup; it does not
wait for the continuous backup to finish naturally or attempt a final registry
refresh.

For OAuth, select a named provider in `spec.schemaRegistry.auth` and define it
under `spec.oauth.providers` on either resource. This example uses Azure workload
identity with a federated-token file mounted into the operator pod:

```yaml
schemaRegistry:
  url: https://target-registry.example.com
  auth:
    type: oauth
    provider: registry-oidc
oauth:
  providers:
    registry-oidc:
      type: azure_workload_identity
      scope: api://<api app id>/.default
      clientId: <Azure application client ID>
      tokenFile: /path/to/azure-token
  cache:
    refresh_before_expiry: 1m
```

Only the selected provider is resolved. For `type: oidc_client_credentials`,
set either `tokenEndpointUrl` or `issuer` and mount both client credential files;
`clientAuth` defaults to `basic` and also accepts `post`. Optional
Confluent fields `target_sr_cluster` and `identity_pool_id` stay in `auth`.

Use the chart's `extraVolumes` and `extraVolumeMounts` to mount the credential
directory read-only into the operator pod. OAuth credential paths and optional
`caCert`, `tls.ca_cert`, and the Basic and mTLS credential paths must be
absolute paths inside the operator pod. The operator uses the configured path
as-is; it does not prepend or enforce a namespace directory.
This example selects a provider only for the registry. Broker authentication
requires its own `spec.kafkaCluster.oauth` binding.

Grant write access to these resources only to principals trusted with files
readable by the operator and able to configure their destinations. Restrict
operator egress to approved registries and identity providers.

For Basic authentication, mount both credentials and configure their paths in
`spec.schemaRegistry.auth` on either `KafkaBackup` or `KafkaRestore`:

```yaml
schemaRegistry:
  url: https://registry.example
  auth:
    type: basic
    usernameFilePath: /path/to/registry-username
    passwordFilePath: /path/to/registry-password
```

### Apicurio Registry

Set `spec.apicurioRegistry` on `KafkaBackup` to snapshot Apicurio into the
same backup storage as the Kafka records. It is independent of
`spec.schemaRegistry`; setting both captures both. Use the registry base URL
without `/apis/registry/v3`. The default API version is `v3`; select `v2`
explicitly for Apicurio 2.x.

```yaml
spec:
  apicurioRegistry:
    url: https://apicurio.example:8080
    apiVersion: v3
    auth:
      type: oidc
      tokenUrl: https://identity.example/realms/registry/protocol/openid-connect/token
      clientIdFilePath: /etc/registry/client-id
      clientSecretFilePath: /etc/registry/client-secret
    tls:
      ca_cert: /etc/registry/ca.pem
    backupOptions:
      groups: ["sales-*"]
      includeExport: true
      failOnPartial: true
      snapshotInterval: 15m
```

For Basic authentication, use `usernameFilePath` and `passwordFilePath`. For
mTLS, use `client_cert` and `client_key` with optional `ca_cert`; all are PEM
file paths.
OIDC accepts optional `scope`; omit `auth` or use `type: none` for no
authentication. Mount credential files read-only at absolute paths in the
operator pod. As with the Confluent registry, grant resource write access only
to principals trusted with files readable by the operator.

Apicurio's `backupOptions.snapshotInterval` uses the same positive duration
strings and `15m` default as Confluent. Its `auth.type: oidc` settings are local
to the Apicurio block; they do not reference `spec.oauth.providers`.

For an Apicurio-to-Apicurio restore, set `spec.apicurioRegistry.url` and any
authentication or TLS settings on `KafkaRestore`. The default `preserve` ID
policy uses the registry export archive where required. `spec.registryRestore`
sets provider-neutral restore options and explicit serializer profiles for the
records being replayed. For example, a Confluent-to-Apicurio migration might use:

```yaml
spec:
  apicurioRegistry:
    url: https://target-apicurio.example:8080
  registryRestore:
    source: confluent
    destination: apicurio
    idPolicy: rewrite
    coordinates:
      - sourceGroup: ""
        sourceName: orders-value
        targetGroup: default
        targetName: orders-value
    serializers:
      orders:
        key:
          source: {type: raw}
          target: {type: raw}
        value:
          source: {type: confluent}
          target: {type: apicurio, namespace: default, id_kind: global, width: 8}
```

Map every migrated subject or artifact explicitly and match each serializer
profile to the actual framing, including marking raw keys and values
explicitly. For the reverse migration, set `source: apicurio` and
`destination: confluent`, configure the target under `schemaRegistry`, and
leave `schemaRegistry.restoreOptions` unset. Selecting a destination restores
only that registry. With both registries enabled and no explicit source or
destination, the operator can restore both from their respective snapshots
unless Confluent ID rewriting would conflict with the Apicurio record transform.
`registryRestore.dryRun: true` validates configuration and routing only; it
does not plan against live registries or replay Kafka records.
Provider-neutral restore journals are stored under the operator pod's
`/tmp/kafka-backup-operator/registry-restore`; they do not survive pod replacement
with the default ephemeral volume.

## Backup Retention

Operator-managed `KafkaBackup` retention is disabled by default. Enable it per backup when you want the operator to prune complete backup sets from storage after a successful backup run:

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaBackup
metadata:
  name: production-backup
spec:
  kafkaCluster:
    bootstrapServers:
      - kafka:9092
  topics:
    - orders
  storage:
    storageType: pvc
    pvc:
      claimName: kafka-backups
  schedule: "0 0 2 * * * *"
  stopAtCurrentOffsets: true
  retention:
    enabled: true
    maxAgeDays: 30
    keepLast: 3
    dryRun: false
```

Retention deletes whole backup IDs, not individual segments, so point-in-time restore does not see partially pruned manifests. `keepLast` is a safety guard: if only `maxAgeDays` is set, the operator still keeps at least the newest backup set. Set `dryRun: true` first to report eligible backups without deleting data.

For scheduled point-in-time backups, each run writes a new backup ID. For continuous backups (`continuous: true`), the backup process keeps writing new segment objects as Kafka records are produced. Keep retention windows aligned with restore requirements because deleting old backup sets makes older point-in-time restores unavailable.

Object storage lifecycle policies are still a good option when retention should be managed outside the operator. Operator-managed retention for GCS is not currently wired; use a GCS bucket lifecycle policy for that backend.

The `retentionDays` field belongs to `KafkaBackupValidation` evidence retention and does not control `KafkaBackup` data retention.

### Recurring backup validation

`KafkaBackupValidation` runs once when created and again when its spec changes.
Without `spec.schedule`, it is a one-shot resource: `suspend: false` permits a
run but does not enable recurring checks. Validation does not inherit the
referenced `KafkaBackup` schedule. To run it regularly, set an explicit cron
schedule (six or seven fields, including seconds, in UTC):

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaBackupValidation
metadata:
  name: orders-validation
spec:
  backupRef:
    name: orders-backup
  kafkaCluster:
    bootstrapServers: ["kafka-dr:9092"]
  checks:
    messageCount:
      enabled: true
      topics: ["orders"]
  schedule: "0 30 2 * * *" # Daily at 02:30 UTC
  suspend: false
```

If the backup runs at 02:00 UTC, choose a validation time after its usual
completion, such as 02:30 UTC above. Cron alone does not wait for backup
completion. Omitting `backupRef.backupId` resolves the referenced backup's
current `status.backupId` on every run. Setting an ID pins validation to that
archive instead. Inspect `status.nextScheduledValidation`, `startTime` and
`lastValidationTime` to confirm the cadence. Set `suspend: true` to pause runs.

The message count check reads the configured target Kafka cluster; it is not a
restore dry-run. Compare a completed restore in a quiet target with the same
selected topics. New records, target retention or compaction can produce a real
count difference. `restore --dry-run` and `validate-restore` are separate core
CLI operations that inspect the archive without producing records.

### Restore from Backup

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaRestore
metadata:
  name: restore-orders
spec:
  backupRef:
    name: production-backup
    backupId: "production-backup-20251210-020000"  # Optional: specific backup
  kafkaCluster:
    bootstrapServers:
      - kafka-bootstrap:9092
  topics:
    - orders
  # Optional: Point-in-time recovery
  pitr:
    endTime: "2025-12-10T12:00:00Z"
  # Optional: Restore to different topic
  topicMapping:
    orders: orders-restored
  repartitioning:
    orders-restored:
      strategy: murmur2
      targetPartitions: 6
  createTopics: true
  produceAcks: -1
  produceTimeoutMs: 30000
  # Consumer offsets: either take the groups from the backup's snapshot
  # (KafkaBackup consumerGroupSnapshot: true) ...
  autoConsumerGroups: true
  # ... or name them; their committed offsets are translated through topicMapping
  # (1.4.1+) and committed on the restored topic. Repartitioned topics are skipped.
  # offsetReset:
  #   enabled: true
  #   consumerGroups: [orders-processor]
  #   strategy: header-based          # `manual` only writes the offset mapping report
  # Offset recovery first checks the backup carries the x-original-offset headers
  # and fails before writing anything if not (1.4.0+). `skip` turns that into warnings.
  headerPreflight: auto
  # Header options (1.3.0+): default true / false. For a header-for-header identical
  # restore of an archive taken with includeOffsetHeaders (the backup default), use
  # includeOriginalOffsetHeader: false + stripOffsetHeaders: true.
  includeOriginalOffsetHeader: true
  stripOffsetHeaders: false
  # Required when restoring all topics or explicit topics back to the same names.
  # Keep false when using topicMapping to restore into separate target topics.
  purgeTopics: false
  # rollback.snapshotBeforeRestore / autoRollbackOnFailure are accepted but not
  # implemented yet: no offset snapshot is taken and a failed restore is not rolled back.
```

### Reset Consumer Offsets

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaOffsetReset
metadata:
  name: reset-consumer
spec:
  kafkaCluster:
    bootstrapServers:
      - kafka-bootstrap:9092
  consumerGroups:
    - my-consumer-group
  topics:
    - orders
  resetStrategy: to-earliest
```

To move a group onto restored data, reset it from the offset mapping a `KafkaRestore` wrote
(`restore-orders` above needs `autoConsumerGroups` or `offsetReset.enabled` to write one). The
group's committed source offsets are translated through the restore's `topicMapping` /
`partitionMapping`, and the reset waits in `Pending` until the restore has completed, so both
resources can be applied together (1.4.1+):

```yaml
apiVersion: kafka.oso.sh/v1alpha1
kind: KafkaOffsetReset
metadata:
  name: reset-from-restore
spec:
  kafkaCluster:
    bootstrapServers:
      - kafka-bootstrap:9092
  consumerGroups:
    - orders-processor
  resetStrategy: from-mapping
  offsetMappingRef:
    restoreName: restore-orders
```

The mapping report is written to the operator pod's local disk (`status.offsetMappingPath` on the
restore) and does not survive an operator restart; for PVC-backed restores it is stored next to the
backup instead.

## Helm Values

Key configuration options for the Helm chart:

```yaml
# values.yaml
replicaCount: 1              # >1 = warm standbys (see "High availability and upgrades")

updateStrategy:              # never schedule two operator pods at once (issue #79)
  type: RollingUpdate
  rollingUpdate:
    maxSurge: 0
    maxUnavailable: 1

terminationGracePeriodSeconds: 60   # time for a running backup to finalize on shutdown

leaderElection:              # only the lease holder runs the controllers
  enabled: true
  leaseDuration: 15s
  renewDeadline: 10s
  retryPeriod: 2s

image:
  repository: ghcr.io/osodevops/kafka-backup-operator
  tag: ""  # Defaults to appVersion

serviceAccount:
  create: true
  annotations: {}

# Azure Workload Identity
azureWorkloadIdentity:
  enabled: false
  clientId: ""

# Logging
logging:
  level: "info,kafka_backup_operator=debug"

# Metrics
metrics:
  enabled: true
  serviceMonitor:
    enabled: false
    interval: 30s

# Resources
resources:
  requests:
    cpu: 100m
    memory: 128Mi
  limits:
    cpu: 500m
    memory: 512Mi

# Extra pod volumes and mounts
extraVolumes:
  - name: kafka-tls
    secret:
      secretName: kafka-tls-certs
  - name: custom-config
    configMap:
      name: kafka-backup-config

extraVolumeMounts:
  - name: kafka-tls
    mountPath: /certs/kafka
    readOnly: true
  - name: custom-config
    mountPath: /config
    readOnly: true

# Extra env vars for custom CA trust / endpoint behavior
extraEnv:
  - name: SSL_CERT_FILE
    value: /etc/internal-certs/ca.crt
```

## High availability and upgrades

The operator is a single writer: exactly one replica may run the controllers
at a time, otherwise two pods decide the same schedules independently and can
execute the same backup twice (issue #79). Two mechanisms enforce that:

- **`updateStrategy`** (default `RollingUpdate` with `maxSurge: 0`,
  `maxUnavailable: 1`) — the outgoing pod is deleted before its replacement is
  created, so at most one operator pod is scheduled at any time. `type:
  Recreate` additionally waits for the old pod to be fully gone, but an
  existing release managed with server-side apply (Helm 4) cannot switch to it
  in place — Kubernetes forbids the API-defaulted `rollingUpdate` block
  together with `Recreate`. Use it on fresh installs, or remove the block
  first: `kubectl patch deploy <release> --type=json -p '[{"op":"remove","path":"/spec/strategy/rollingUpdate"}]'`.
- **Leader election** (`leaderElection.enabled`, default `true`) — replicas
  compete for the Lease `<release fullname>-leader` in the operator namespace
  (`kubectl get lease -n <ns>`). Only the holder runs the controllers; the
  others stand by (`/readyz` returns `standby`). On shutdown the leader asks a
  running backup or restore to stop — the engine checkpoints, syncs its offset
  database and writes its manifest — then releases the lease, so the successor
  takes over within about one `retryPeriod`; after a crash the standby waits
  `leaseDuration` (15s). A leader that cannot renew within `renewDeadline`
  exits and is restarted by the kubelet as a candidate. Give the drain time
  with `terminationGracePeriodSeconds` (default 60).

For a warm standby run `replicaCount: 2`: the second pod becomes `Ready` as a
standby and acquires the lease as soon as the leader releases it. `/readyz`
returns `503 leader election pending` until a replica has observed the lease
at least once, so an install whose ServiceAccount lacks the
`coordination.k8s.io/leases` rule (rendered by the chart when leader election
is enabled) fails `helm upgrade --wait` instead of running silently. Set
`leaderElection.enabled=false` to opt out. The gauge
`kafka_backup_operator_leader{identity}` is `1` on the leader.

## Azure Workload Identity Setup

For secure, secretless authentication to Azure Blob Storage:

```bash
# Enable Workload Identity on AKS
az aks update --resource-group myRG --name myAKS \
  --enable-oidc-issuer --enable-workload-identity

# Create managed identity
az identity create --resource-group myRG --name kafka-backup-identity

# Assign Storage Blob Data Contributor role
az role assignment create \
  --assignee-object-id $(az identity show -g myRG -n kafka-backup-identity --query principalId -o tsv) \
  --role "Storage Blob Data Contributor" \
  --scope /subscriptions/.../storageAccounts/mystorageaccount

# Create federated credential
az identity federated-credential create \
  --resource-group myRG \
  --identity-name kafka-backup-identity \
  --name kafka-backup-fedcred \
  --issuer $(az aks show -g myRG -n myAKS --query oidcIssuerProfile.issuerUrl -o tsv) \
  --subject system:serviceaccount:kafka-backup-system:kafka-backup-operator \
  --audience api://AzureADTokenExchange

# Install with Workload Identity enabled
helm install kafka-backup-operator oso/kafka-backup-operator \
  --namespace kafka-backup-system \
  --set azureWorkloadIdentity.enabled=true \
  --set azureWorkloadIdentity.clientId=$(az identity show -g myRG -n kafka-backup-identity --query clientId -o tsv)
```

See [docs/azure-workload-identity.md](docs/azure-workload-identity.md) for detailed setup instructions.

## Monitoring

The operator serves every metric it produces from a single endpoint on container
port 8080. Backups run in-process, so there is no separate job pod to scrape:
one Service, one ServiceMonitor, one target.

### Operator metrics

| Metric | Type | Description |
| -------- | ------ | ------------- |
| `kafka_backup_operator_build_info` | gauge | Always 1, labelled with the operator `version` |
| `kafka_backup_operator_health` | gauge | Operator health (1 = healthy) |
| `kafka_backup_operator_managed_resources` | gauge | Resources watched, by `kind` |
| `kafka_backup_operator_reconciliations_total` | counter | Reconciliation attempts, by `kind` |
| `kafka_backup_operator_reconciliation_errors_total` | counter | Reconciliation failures, by `kind` |
| `kafka_backup_operator_reconcile_duration_seconds` | histogram | Reconciliation duration, by `kind` |
| `kafka_backup_operator_cleanups_total` | counter | Finalizer cleanups, by `kind` |
| `kafka_backup_operator_backups_total` | counter | Backups by `outcome` |
| `kafka_backup_operator_backup_duration_seconds` | histogram | Backup duration |
| `kafka_backup_operator_backup_size_bytes` | gauge | Size of the last backup |
| `kafka_backup_operator_backup_records_total` | gauge | Records in the last backup |
| `kafka_backup_operator_restores_total` | counter | Restores by `outcome` |
| `kafka_backup_operator_restore_duration_seconds` | histogram | Restore duration |
| `kafka_backup_operator_validations_total` | counter | Validations by `outcome` |
| `kafka_backup_operator_validation_duration_seconds` | histogram | Validation duration |
| `kafka_backup_operator_offset_resets_total` | counter | Offset resets by `outcome` |
| `kafka_backup_operator_offset_reset_duration_seconds` | histogram | Offset reset duration |

Per-resource series are labelled `resource_namespace` and `name`. The label is
deliberately **not** called `namespace`: a Prometheus scrape already attaches its
own `namespace` target label, and the collision would rename the exposed one to
`exported_namespace`, hiding these series from the obvious query.

### Backup runtime metrics

With `spec.metrics.enabled` (the default), kafka-backup-core's runtime metrics
are exported on the same endpoint under the `kafka_backup_` prefix, labelled by
`backup_id`. A running backup emits `kafka_backup_records_total`,
`kafka_backup_bytes_total`, `kafka_backup_uncompressed_bytes_total`,
`kafka_backup_compressed_bytes_total`, `kafka_backup_compression_ratio`,
`kafka_backup_lag_records`, `kafka_backup_lag_records_sum`,
`kafka_backup_storage_write_bytes_total` (labelled with the storage `backend`),
`kafka_backup_storage_write_latency_seconds` and `kafka_backup_missing_topics`
(literal topics absent from the cluster under `onMissingTopic: warn`; 0 otherwise).
Further families — throughput,
snapshot progress, retries, rebalances — appear once a backup exercises the
corresponding code path.

Set `spec.metrics.enabled: false` on a `KafkaBackup` to leave them out. The
number of distinct topic/partition label sets is capped operator-wide by
`metrics.maxPartitionLabels` (Helm) / `METRICS_MAX_PARTITION_LABELS` (env),
defaulting to 100; set 0 for no cap.

### ServiceMonitor (Prometheus Operator)

```yaml
# Enable in Helm values
metrics:
  serviceMonitor:
    enabled: true
    interval: 30s
    labels:
      release: prometheus
```

Verify the endpoint directly with:

```bash
kubectl -n <namespace> port-forward svc/kafka-backup-operator-metrics 8080:8080
curl -s http://127.0.0.1:8080/metrics | grep -E '^kafka_backup_(operator_)?'
```

## Disaster Recovery Workflow

1. **Normal Operation**: `KafkaBackup` runs on schedule, storing backups to cloud storage
2. **Disaster Occurs**: Kafka cluster fails or data is corrupted
3. **Recovery**:
   - Identify the backup to restore from: `kubectl get kafkabackup my-backup -o yaml`
   - Create a `KafkaRestore` resource pointing to the backup
   - Monitor progress: `kubectl get kafkarestore -w`
4. **Consumer offsets**: recover them as part of the restore (`autoConsumerGroups` or `offsetReset`), or afterwards with a `KafkaOffsetReset` using `resetStrategy: from-mapping` and the restore's name

## Architecture

```text
┌─────────────────────────────────────────────────────────────────┐
│                    Kubernetes Cluster                           │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │              kafka-backup-operator                        │  │
│  │  ┌─────────────┐ ┌─────────────┐ ┌─────────────────────┐  │  │
│  │  │   Backup    │ │   Restore   │ │   Offset Reset/     │  │  │
│  │  │ Controller  │ │ Controller  │ │   Rollback Ctrl     │  │  │
│  │  └──────┬──────┘ └──────┬──────┘ └──────────┬──────────┘  │  │
│  │         │               │                    │            │  │
│  │         └───────────────┼────────────────────┘            │  │
│  │                         │                                 │  │
│  │                         ▼                                 │  │
│  │              ┌─────────────────────┐                      │  │
│  │              │  kafka-backup-core  │                      │  │
│  │              │     (Rust lib)      │                      │  │
│  │              └─────────────────────┘                      │  │
│  └───────────────────────────────────────────────────────────┘  │
│                              │                                  │
│                              ▼                                  │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │                    Kafka Cluster                          │  │
│  └───────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                        Cloud Storage                            │
│      ┌──────────┐    ┌──────────┐    ┌──────────┐               │
│      │   S3     │    │  Azure   │    │   GCS    │               │
│      │          │    │   Blob   │    │          │               │
│      └──────────┘    └──────────┘    └──────────┘               │
└─────────────────────────────────────────────────────────────────┘
```

## Development

### Building from Source

```bash
# Clone the repository
git clone https://github.com/osodevops/kafka-backup-operator.git
cd kafka-backup-operator

# Build
cargo build --release

# Generate CRDs
cargo run --bin crdgen > deploy/crds/all.yaml

# Run tests
cargo test
```

### Local Development with Minikube

See [minikube/README.md](minikube/README.md) for local development setup with Confluent for Kubernetes.

## Contributing

Contributions are welcome! Please read our [Contributing Guide](CONTRIBUTING.md) for details on the process for submitting pull requests.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Support

- **Issues**: [GitHub Issues](https://github.com/osodevops/kafka-backup-operator/issues)
- **Discussions**: [GitHub Discussions](https://github.com/osodevops/kafka-backup-operator/discussions)

## Related Projects

- [kafka-backup-core](https://github.com/osodevops/kafka-backup) - The core backup library
- [OSO DevOps Helm Charts](https://github.com/osodevops/helm-charts) - Helm chart repository
