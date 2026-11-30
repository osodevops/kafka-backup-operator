//! KafkaRestore Custom Resource Definition

use chrono::{DateTime, Utc};
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::adapters::{registry_auth_schema, OauthSpec, RegistryAuthSpec};

use super::{CircuitBreakerSpec, Condition, KafkaClusterSpec, RateLimitingSpec, StorageSpec};

/// KafkaRestore resource specification
#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "kafka.oso.sh",
    version = "v1alpha1",
    kind = "KafkaRestore",
    plural = "kafkarestores",
    singular = "kafkarestore",
    shortname = "kr",
    namespaced,
    status = "KafkaRestoreStatus",
    printcolumn = r#"{"name": "Phase", "type": "string", "jsonPath": ".status.phase"}"#,
    printcolumn = r#"{"name": "Progress", "type": "string", "jsonPath": ".status.progressPercent"}"#,
    printcolumn = r#"{"name": "Records", "type": "integer", "jsonPath": ".status.recordsRestored"}"#,
    printcolumn = r#"{"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct KafkaRestoreSpec {
    /// Reference to backup to restore from
    pub backup_ref: BackupRef,

    /// Target Kafka cluster (can differ from backup source)
    pub kafka_cluster: KafkaClusterSpec,

    /// Schema registry connection configuration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_registry: Option<SchemaRegistryRestoreConfig>,

    /// Apicurio Registry destination configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apicurio_registry: Option<crate::adapters::ApicurioRegistrySpec>,

    /// Provider-neutral registry restore and migration options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_restore: Option<crate::adapters::RegistryRestoreSpec>,

    /// Named OAuth providers for use in auth configurations
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth: Option<OauthSpec>,

    /// Topics to restore (empty = all topics from backup)
    #[serde(default)]
    pub topics: Vec<String>,

    /// Point-in-time recovery configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pitr: Option<PitrSpec>,

    /// Topic remapping (source -> target)
    #[serde(default)]
    pub topic_mapping: std::collections::HashMap<String, String>,

    /// Partition remapping (source -> target)
    #[serde(default)]
    #[schemars(schema_with = "partition_mapping_schema")]
    pub partition_mapping: std::collections::HashMap<i32, i32>,

    /// Per-topic repartitioning, keyed by target topic name
    #[serde(default)]
    pub repartitioning: std::collections::HashMap<String, TopicRepartitioningSpec>,

    /// Consumer offset reset configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset_reset: Option<OffsetResetSpec>,

    /// Rollback safety configuration. Not implemented yet: no offset snapshot
    /// is taken and no automatic rollback runs; the fields are accepted for
    /// forward compatibility.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rollback: Option<RollbackSpec>,

    /// Rate limiting configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limiting: Option<RateLimitingSpec>,

    /// Kafka circuit breaker (advisory: logs state changes, never blocks
    /// requests). Core defaults apply when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<CircuitBreakerSpec>,

    /// Dry run mode (validate without executing)
    #[serde(default)]
    pub dry_run: bool,

    /// Batch size for producing to the target cluster
    #[serde(default = "default_produce_batch_size")]
    pub produce_batch_size: usize,

    /// Producer acknowledgement level (-1 = all, 1 = leader, 0 = none)
    #[serde(default = "default_produce_acks")]
    pub produce_acks: i16,

    /// Broker-side produce timeout in milliseconds
    #[serde(default = "default_produce_timeout_ms")]
    pub produce_timeout_ms: i32,

    /// Purge target topics before restore using Kafka DeleteRecords.
    /// Required for restore-all or explicit same-topic restores.
    #[serde(default)]
    pub purge_topics: bool,

    /// Load consumer groups from the backup consumer-groups snapshot
    #[serde(default)]
    pub auto_consumer_groups: bool,

    /// Create missing topics during restore
    /// When enabled, topics that exist in the backup but not in the target cluster
    /// will be automatically created before restoring data.
    #[serde(default)]
    pub create_topics: bool,

    /// Default replication factor for auto-created topics
    /// If not specified, the broker's default replication factor is used.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_replication_factor: Option<i16>,

    /// Add `x-original-offset`, `x-original-timestamp` and `x-source-partition` headers to
    /// every restored record (also implied by header-based consumer offset recovery).
    /// Default: true — the operator has always done this; note the kafka-backup CLI default is false.
    #[serde(default = "default_true")]
    pub include_original_offset_header: bool,

    /// Remove the headers kafka-backup added at backup time (`x-original-offset`,
    /// `x-original-timestamp`, `x-source-cluster`, `x-source-partition`) from archived records
    /// before producing, so restored records match the source header-for-header
    /// (kafka-backup-core >= 0.19.0). Default: false.
    #[serde(default)]
    pub strip_offset_headers: bool,

    /// Phase 1 header preflight (kafka-backup-core >= 0.20). Before a restore
    /// that recovers consumer offsets (`offsetReset` or `autoConsumerGroups`)
    /// touches the target, core scans the backup for the offset-tracking
    /// headers and fails without writing anything if coverage is incomplete.
    /// `auto` (default) scans only when offsets are recovered; `full` always
    /// scans; `skip` never scans and turns preflight errors into warnings.
    #[serde(default)]
    pub header_preflight: HeaderPreflightPolicy,
}

/// Header preflight mode for a restore
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum HeaderPreflightPolicy {
    /// Scan when consumer offsets are recovered
    #[default]
    Auto,
    /// Always scan
    Full,
    /// Never scan
    Skip,
}

fn partition_mapping_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    // Integer-keyed maps emit patternProperties, which Kubernetes CRDs forbid.
    // Serde still parses the keys as i32.
    std::collections::HashMap::<String, i32>::json_schema(generator)
}

fn default_produce_batch_size() -> usize {
    1000
}

fn default_produce_acks() -> i16 {
    -1
}

fn default_produce_timeout_ms() -> i32 {
    30_000
}

/// Per-topic repartitioning configuration
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TopicRepartitioningSpec {
    /// Repartitioning strategy (murmur2 or automatic)
    #[serde(default = "default_repartitioning_strategy")]
    pub strategy: String,

    /// Number of partitions in the target topic
    pub target_partitions: i32,
}

fn default_repartitioning_strategy() -> String {
    "murmur2".to_string()
}

/// Backup reference for restore
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BackupRef {
    /// KafkaBackup resource name
    pub name: String,

    /// Namespace (defaults to same namespace)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,

    /// Specific backup ID (if multiple backups exist)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backup_id: Option<String>,

    /// Alternative: Direct storage reference (for external backups)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageSpec>,
}

/// Point-in-time recovery specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PitrSpec {
    /// Start timestamp (epoch milliseconds)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_timestamp: Option<i64>,

    /// End timestamp (epoch milliseconds)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_timestamp: Option<i64>,

    /// Alternative: Start time as ISO 8601 string
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_time: Option<DateTime<Utc>>,

    /// Alternative: End time as ISO 8601 string
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_time: Option<DateTime<Utc>>,
}

/// Offset reset specification for restore
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OffsetResetSpec {
    /// Enable offset reset as part of restore
    #[serde(default)]
    pub enabled: bool,

    /// Consumer groups to reset
    pub consumer_groups: Vec<String>,

    /// Reset strategy (manual, auto, dry_run)
    #[serde(default = "default_offset_strategy")]
    pub strategy: String,
}

fn default_offset_strategy() -> String {
    "manual".to_string()
}

/// Rollback safety specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RollbackSpec {
    /// Create snapshot before restore (not implemented yet; no snapshot is taken)
    #[serde(default = "default_true")]
    pub snapshot_before_restore: bool,

    /// Snapshot retention (hours)
    #[serde(default = "default_retention_hours")]
    pub snapshot_retention_hours: u32,

    /// Auto-rollback on failure (not implemented yet; a failed restore is not rolled back)
    #[serde(default)]
    pub auto_rollback_on_failure: bool,

    /// Snapshot storage (defaults to operator storage)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_storage: Option<SnapshotStorageSpec>,
}

fn default_true() -> bool {
    true
}

fn default_retention_hours() -> u32 {
    24
}

/// Snapshot storage specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotStorageSpec {
    /// PVC name for snapshots
    pub pvc_name: String,

    /// Sub-path within PVC
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_path: Option<String>,
}

/// Schema Registry restore configuration
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SchemaRegistryRestoreConfig {
    /// Set to `false` to keep the section but skip the registry.
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// Schema Registry URL, for example `https://schema-registry:8081`.
    pub url: String,

    /// How to authenticate. Default: no authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(schema_with = "registry_auth_schema")]
    pub auth: Option<RegistryAuthSpec>,

    /// Server certificate verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<SchemaRegistryTls>,

    /// Timeouts, retries and the rate limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<SchemaRegistryConnectionConfig>,

    /// How schemas are restored into the target registry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_options: Option<SchemaRegistryRestoreOptions>,
}

/// `schema_registry.tls`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SchemaRegistryTls {
    /// Path to a PEM CA certificate that signs the registry's certificate.
    #[serde(default)]
    pub ca_cert: Option<String>,
}

/// `schema_registry.connection`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SchemaRegistryConnectionConfig {
    /// Request timeout in milliseconds (default 30000).
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,

    /// Retries of a read after a 429, a 5xx or a connection error
    /// (default 3). Writes are never retried blindly.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,

    /// First retry backoff in milliseconds; doubles per attempt (default 1000).
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: u64,

    /// Maximum requests per second (default 25).
    #[serde(default = "default_rate_limit_rps")]
    pub rate_limit_rps: u32,
}

fn default_timeout_ms() -> u64 {
    30_000
}

fn default_max_retries() -> u32 {
    3
}

fn default_retry_backoff_ms() -> u64 {
    1_000
}

fn default_rate_limit_rps() -> u32 {
    25
}

impl Default for SchemaRegistryConnectionConfig {
    fn default() -> Self {
        Self {
            timeout_ms: default_timeout_ms(),
            max_retries: default_max_retries(),
            retry_backoff_ms: default_retry_backoff_ms(),
            rate_limit_rps: default_rate_limit_rps(),
        }
    }
}

// Note: This is a direct copy of the 'kafka_backup_core::schema_registry::SchemaRestoreOptions'
// structure. Without it, these fields are not included in the generated CRD
// schema due to Rust's orphan rule requiring that either the trait or type for
// which the trait is being implemented must be defined in the same crate as
// the impl. More info on the orphan rule:
// https://doc.rust-lang.org/reference/items/implementations.html#orphan-rules
/// `schema_registry.restore`. The registry in `schema_registry.url` is the
/// target. `restore` and `three-phase-restore` restore it before the
/// records; `restore --schema-only` restores only the registry.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SchemaRegistryRestoreOptions {
    /// `preserve_ids` (default) or `into_existing`.
    #[serde(default)]
    pub strategy: SchemaRestoreStrategy,

    /// `into_existing` only. When an original ID or version is held by a
    /// different schema, register the schema normally (new ID) and rewrite
    /// the schema IDs in the restored Confluent wire-format records
    /// (`restore.rewrite_schema_ids`, limited to the restored topics unless
    /// `restore.schema_id_rewrite_topics` is set). Off (strict): any such
    /// conflict fails the restore before the target is changed.
    #[serde(default)]
    pub rewrite_ids: bool,

    /// Register versions that were soft-deleted in the source with their
    /// original IDs and version numbers, then soft-delete them again
    /// (default true). Off: soft-deleted versions are not restored.
    #[serde(default = "default_true")]
    pub restore_soft_deleted: bool,

    /// Apply the backup's global (and context) compatibility and mode.
    /// Default: true for `preserve_ids`, false for `into_existing` (a shared
    /// registry keeps its own global settings).
    #[serde(default)]
    pub restore_global_config: Option<bool>,

    /// After the restore, check that every restored (subject, version)
    /// resolves to the expected ID, an identical schema, the same references
    /// and the same deleted state, and that subject compatibility and mode
    /// match the backup (default true).
    #[serde(default = "default_true")]
    pub verify: bool,

    /// The target's schema version limit, if it has one. Confluent Cloud
    /// Stream Governance packages count soft-deleted versions. The restore
    /// fails before any change when it would exceed the limit. The Schema
    /// Registry API does not expose the limit, so it cannot be detected.
    #[serde(default)]
    pub max_schema_versions: Option<u64>,

    /// Subject renames (source -> target). Applied to references too.
    #[serde(default)]
    pub subject_mapping: std::collections::HashMap<String, String>,

    /// Plan only: report what would be registered, skipped, rewritten or in
    /// conflict, and change nothing. `restore.dry_run` implies it.
    #[serde(default)]
    pub dry_run: bool,
}

/// How the Schema Registry restore treats the target registry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SchemaRestoreStrategy {
    /// The target must be empty (no subjects, soft-deleted included). The
    /// registry and each context are put in IMPORT mode; every version is
    /// registered with its original ID and version number; compatibility and
    /// modes are restored. A target that already holds exactly this backup
    /// (a re-run) is left unchanged. Resume a partly failed run with
    /// `into_existing`.
    #[default]
    PreserveIds,

    /// The target already has schemas (for example a shared Confluent Cloud
    /// environment). Per version: the same ID with an identical schema is
    /// skipped; a free ID and version is registered under subject-level
    /// IMPORT mode; an ID or version held by a different schema is a
    /// conflict (strict: the restore fails before any change; `rewrite_ids`:
    /// registered with a new ID). Never overwrites a version.
    IntoExisting,
}

/// KafkaRestore status
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KafkaRestoreStatus {
    /// Current phase (Pending, Running, Completed, Failed, RolledBack)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,

    /// Human-readable message
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,

    /// Start time
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_time: Option<DateTime<Utc>>,

    /// Completion time
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_time: Option<DateTime<Utc>>,

    /// Progress percentage (0-100)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress_percent: Option<f64>,

    /// Records restored
    #[serde(skip_serializing_if = "Option::is_none")]
    pub records_restored: Option<u64>,

    /// Bytes restored
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_restored: Option<u64>,

    /// Segments processed
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segments_processed: Option<u64>,

    /// Current topic being restored
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_topic: Option<String>,

    /// Throughput (records per second)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_records_per_sec: Option<f64>,

    /// ETA (milliseconds)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub eta_ms: Option<u64>,

    /// Rollback status
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rollback: Option<RollbackStatus>,

    /// Offset mapping path (for post-restore offset reset)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset_mapping_path: Option<String>,

    /// Observed generation
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,

    /// Status conditions
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

/// Rollback status information
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RollbackStatus {
    /// Snapshot ID
    pub snapshot_id: String,

    /// Snapshot time
    pub snapshot_time: DateTime<Utc>,

    /// Snapshot storage path
    pub snapshot_path: String,

    /// Whether rollback is available
    pub rollback_available: bool,

    /// Snapshot expiry time
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}
