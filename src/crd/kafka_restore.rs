//! KafkaRestore Custom Resource Definition

use chrono::{DateTime, Utc};
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::adapters::{
    ApicurioRegistrySpec, OauthSpec, RegistryRestoreSpec, SchemaRegistryRestoreConfig,
};

use super::{
    default_true, CircuitBreakerSpec, Condition, KafkaClusterSpec, RateLimitingSpec, StorageSpec,
};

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
    pub apicurio_registry: Option<ApicurioRegistrySpec>,

    /// Provider-neutral registry restore and migration options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_restore: Option<RegistryRestoreSpec>,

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
    pub topic_mapping: HashMap<String, String>,

    /// Partition remapping (source -> target)
    #[serde(default)]
    #[schemars(schema_with = "partition_mapping_schema")]
    pub partition_mapping: HashMap<i32, i32>,

    /// Per-topic repartitioning, keyed by target topic name
    #[serde(default)]
    pub repartitioning: HashMap<String, TopicRepartitioningSpec>,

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
    HashMap::<String, i32>::json_schema(generator)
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
