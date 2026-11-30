//! KafkaBackup Custom Resource Definition

use std::time::Duration;

use chrono::{DateTime, Utc};
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::adapters::{registry_auth_schema, OauthClusterBinding, OauthSpec, RegistryAuthSpec};

use crate::crd::kafka_restore::{SchemaRegistryConnectionConfig, SchemaRegistryTls};

/// KafkaBackup resource specification
#[derive(CustomResource, Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[kube(
    group = "kafka.oso.sh",
    version = "v1alpha1",
    kind = "KafkaBackup",
    plural = "kafkabackups",
    singular = "kafkabackup",
    shortname = "kb",
    namespaced,
    status = "KafkaBackupStatus",
    printcolumn = r#"{"name": "Phase", "type": "string", "jsonPath": ".status.phase"}"#,
    printcolumn = r#"{"name": "Last Backup", "type": "string", "jsonPath": ".status.lastBackupTime"}"#,
    printcolumn = r#"{"name": "Records", "type": "integer", "jsonPath": ".status.recordsProcessed"}"#,
    printcolumn = r#"{"name": "Resumable", "type": "boolean", "jsonPath": ".status.resumable"}"#,
    printcolumn = r#"{"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct KafkaBackupSpec {
    /// Kafka cluster connection configuration
    pub kafka_cluster: KafkaClusterSpec,

    /// Schema registry connection configuration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_registry: Option<SchemaRegistryBackupConfig>,

    /// Apicurio Registry snapshot configuration, independent of Confluent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apicurio_registry: Option<crate::adapters::ApicurioBackupSpec>,

    /// Named OAuth providers for use in auth configurations
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth: Option<OauthSpec>,

    /// Topics to backup
    pub topics: Vec<String>,

    /// Topics to leave out, names or globs (* and ?). Applied after `topics`, so
    /// `topics: ["*"]` with an exclude list also backs up every topic created later.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_topics: Vec<String>,

    /// What to do when a literal (non-glob) entry in `topics` does not exist in
    /// the cluster: `fail` (default) fails the backup; `warn` skips it, records
    /// it in the manifest's `missing_topics` and the `kafka_backup_missing_topics`
    /// gauge, and backs up the rest. Globs that match nothing are always skipped.
    #[serde(default)]
    pub on_missing_topic: OnMissingTopicPolicy,

    /// Storage configuration
    pub storage: StorageSpec,

    /// Compression algorithm (none, lz4, zstd)
    #[serde(default = "default_compression")]
    pub compression: String,

    /// Compression level (1-22 for zstd)
    #[serde(default = "default_compression_level")]
    pub compression_level: i32,

    /// Maximum segment size in bytes before rotating
    #[serde(default = "default_segment_max_bytes")]
    pub segment_max_bytes: u64,

    /// Maximum segment age in milliseconds before rotating
    #[serde(default = "default_segment_max_interval_ms")]
    pub segment_max_interval_ms: u64,

    /// Run continuously instead of completing after one pass
    #[serde(default)]
    pub continuous: bool,

    /// Snapshot mode: stop once current high watermarks are backed up
    #[serde(default)]
    pub stop_at_current_offsets: bool,

    /// Add `x-original-offset` / `x-original-timestamp` headers to every archived record
    /// (Phase 1 of the three-phase restore). Default: true. Set to false for an archive
    /// whose records carry only their original headers.
    #[serde(default = "default_true")]
    pub include_offset_headers: bool,

    /// Source cluster identifier recorded in manifests and offset headers
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_cluster_id: Option<String>,

    /// Poll interval for continuous mode in milliseconds
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,

    /// Per-partition no-progress retry budget in seconds (default 30, 0–3600).
    /// Zero fails immediately on the first empty Fetch below the captured end.
    /// Includes backoff and subsequent requests; resets when offsets advance.
    /// Expiry fails the backup while preserving its durable prefix.
    #[serde(default = "default_empty_fetch_retry_secs")]
    #[schemars(range(min = 0, max = 3600))]
    pub empty_fetch_retry_secs: u64,

    /// Snapshot consumer group offsets to storage after each backup cycle
    #[serde(default)]
    pub consumer_group_snapshot: bool,

    /// Cron schedule for automated backups
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,

    /// Checkpoint configuration for resumable backups
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<CheckpointSpec>,

    /// Rate limiting configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limiting: Option<RateLimitingSpec>,

    /// Kafka circuit breaker (advisory: logs state changes, never blocks
    /// requests). Core defaults apply when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<CircuitBreakerSpec>,

    /// Backup retention policy. Disabled unless explicitly enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention: Option<RetentionSpec>,

    /// Suspend backups (useful for maintenance)
    #[serde(default)]
    pub suspend: bool,

    /// Metrics configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<MetricsSpec>,
}

/// Handling of literal topics that are absent from the source cluster
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OnMissingTopicPolicy {
    /// Fail the backup
    #[default]
    Fail,
    /// Log a warning, record the topic as missing and continue
    Warn,
}

fn default_compression() -> String {
    "zstd".to_string()
}

fn default_compression_level() -> i32 {
    3
}

fn default_segment_max_bytes() -> u64 {
    128 * 1024 * 1024
}

fn default_segment_max_interval_ms() -> u64 {
    60_000
}

fn default_poll_interval_ms() -> u64 {
    100
}

/// Kafka cluster connection specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
#[schemars(transform = broker_oauth_validation)]
pub struct KafkaClusterSpec {
    /// Bootstrap servers
    pub bootstrap_servers: Vec<String>,

    /// Security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL).
    /// OAUTHBEARER is a TLS-only alias for SASL_SSL with an OAuth binding.
    #[serde(default = "default_security_protocol")]
    pub security_protocol: String,

    /// TLS configuration secret reference
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls_secret: Option<TlsSecretRef>,

    /// Separate CA certificate secret (overrides caKey in tlsSecret when both are set).
    /// Useful for Strimzi where the cluster CA and client certificates are in separate secrets.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca_secret: Option<CaSecretRef>,

    /// SASL configuration secret reference
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sasl_secret: Option<SaslSecretRef>,

    /// Which OAuth token provider this cluster authenticates with, and the SASL extensions sent
    /// with its tokens (Confluent Cloud's `logicalCluster` / `identityPoolId`). Required when
    /// `securityProtocol: OAUTHBEARER`, and supported with `SASL_SSL`.
    /// `provider` names a key of `spec.oauth.providers`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(schema_with = "crate::adapters::broker_oauth_schema")]
    pub oauth: Option<OauthClusterBinding>,

    /// Kafka TCP connection tuning
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<KafkaConnectionSpec>,
}

fn broker_oauth_validation(schema: &mut schemars::Schema) {
    schema.ensure_object().insert(
        "x-kubernetes-validations".to_string(),
        serde_json::json!([{
            "rule": "!has(self.securityProtocol) || self.securityProtocol.lowerAscii() != 'oauthbearer' || has(self.oauth)",
            "message": "securityProtocol OAUTHBEARER requires kafkaCluster.oauth"
        }]),
    );
}

fn default_security_protocol() -> String {
    "PLAINTEXT".to_string()
}

/// Kafka TCP connection tuning
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KafkaConnectionSpec {
    /// Enable TCP keepalive
    #[serde(default = "default_true")]
    pub tcp_keepalive: bool,

    /// Time in seconds before the first keepalive probe
    #[serde(default = "default_keepalive_time_secs")]
    pub keepalive_time_secs: u64,

    /// Interval in seconds between keepalive probes
    #[serde(default = "default_keepalive_interval_secs")]
    pub keepalive_interval_secs: u64,

    /// Enable TCP_NODELAY
    #[serde(default = "default_true")]
    pub tcp_nodelay: bool,

    /// Number of TCP connections to maintain per broker
    #[serde(default = "default_connections_per_broker")]
    pub connections_per_broker: usize,

    /// Produce API version to send, 7 or 8 (unset: 8). Only Produce requests follow it, so it
    /// matters for `KafkaRestore`; the other resources accept and ignore it. The client does not
    /// negotiate API versions yet (`ApiVersions`), so set it for a target broker whose maximum is
    /// lower: Redpanda advertises Produce 0..7 and drops the connection on 8, which surfaces as
    /// `early eof` on every topic. Versions 7 and 8 send the same request (8 only adds per-record
    /// error detail to the response). Versions below 7 are rejected: every batch the client
    /// produces is zstd-compressed, which brokers accept from Produce version 7.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 7, max = 8))]
    pub produce_api_version: Option<i16>,

    /// Broker Fetch wait in milliseconds (default 500, 0–30000). Older Kafka
    /// remote reads may use this too; with KIP-1018 remote reads instead use
    /// broker remote.fetch.max.wait.ms. Does not extend the retry budget.
    #[serde(default = "default_fetch_max_wait_ms")]
    #[schemars(range(min = 0, max = 30000))]
    pub fetch_max_wait_ms: i32,
}

fn default_keepalive_time_secs() -> u64 {
    60
}

fn default_keepalive_interval_secs() -> u64 {
    20
}

fn default_empty_fetch_retry_secs() -> u64 {
    30
}

fn default_fetch_max_wait_ms() -> i32 {
    500
}

fn default_connections_per_broker() -> usize {
    4
}

/// TLS secret reference
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TlsSecretRef {
    /// Secret name
    pub name: String,
    /// CA certificate key in secret
    #[serde(default = "default_ca_key")]
    pub ca_key: String,
    /// Client certificate key in secret
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cert_key: Option<String>,
    /// Client key key in secret
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_key: Option<String>,
}

fn default_ca_key() -> String {
    "ca.crt".to_string()
}

/// Separate CA certificate secret reference (e.g. Strimzi cluster CA)
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CaSecretRef {
    /// Secret name containing the CA certificate
    pub name: String,
    /// Key within the secret for the CA certificate PEM
    #[serde(default = "default_ca_key")]
    pub ca_key: String,
}

/// SASL secret reference
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SaslSecretRef {
    /// Secret name
    pub name: String,
    /// SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
    pub mechanism: String,
    /// Username key in secret
    #[serde(default = "default_username_key")]
    pub username_key: String,
    /// Password key in secret
    #[serde(default = "default_password_key")]
    pub password_key: String,
}

fn default_username_key() -> String {
    "username".to_string()
}

fn default_password_key() -> String {
    "password".to_string()
}

/// Schema Registry backup configuration
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SchemaRegistryBackupConfig {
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

    /// What a backup captures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup_options: Option<SchemaRegistryBackupOptions>,
}

// Note: This is a direct copy of the 'kafka_backup_core::schema_registry::SchemaBackupOptions'
// structure. Without it, these fields are not included in the generated CRD
// schema due to Rust's orphan rule requiring that either the trait or type for
// which the trait is being implemented must be defined in the same crate as
// the impl. More info on the orphan rule:
// https://doc.rust-lang.org/reference/items/implementations.html#orphan-rules
/// Schema Registry backup options.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SchemaRegistryBackupOptions {
    /// Subjects to capture (glob patterns). Default `["*"]`.
    #[serde(default = "default_subject_patterns")]
    pub subjects: Vec<String>,

    /// Subjects to leave out (glob patterns).
    #[serde(default)]
    pub exclude: Vec<String>,

    /// Capture soft-deleted subjects and versions (default true). They hold
    /// schema IDs that records in the backup may still carry; the restore
    /// registers them with their original IDs and soft-deletes them again.
    #[serde(default = "default_true")]
    pub include_soft_deleted: bool,

    /// `all` (default) or `latest`.
    #[serde(default)]
    pub include_versions: SchemaVersionSelection,

    /// Also capture the versions that captured schemas reference when their
    /// subject is outside the filter (or, with `latest`, an older version),
    /// so every reference resolves on restore (default true).
    #[serde(default = "default_true")]
    pub include_references: bool,

    /// A snapshot that could not be completed is always marked incomplete
    /// and cannot be restored. With `failOnPartial: true` the backup
    /// also fails; a failed periodic snapshot stops a continuous Kafka backup
    /// gracefully. With `false` (default) the Kafka data backup's
    /// result decides the resource outcome and the failure is logged as a warning.
    #[serde(default)]
    pub fail_on_partial: bool,

    /// How often a continuous backup (`spec.continuous: true`) takes a new
    /// snapshot. Positive human-readable duration such as `15m` or `500ms`;
    /// default 15 minutes.
    /// One-shot backups snapshot once.
    #[serde(
        default,
        with = "crate::adapters::duration",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<String>")]
    pub snapshot_interval: Option<Duration>,
}

fn default_subject_patterns() -> Vec<String> {
    vec!["*".to_string()]
}

/// Schema versions included in a registry backup.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SchemaVersionSelection {
    #[default]
    All,
    Latest,
}

/// Storage specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StorageSpec {
    /// Storage type (pvc, s3, azure, gcs)
    #[serde(default = "default_storage_type")]
    pub storage_type: String,

    /// PVC storage configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pvc: Option<PvcStorageSpec>,

    /// S3 storage configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s3: Option<S3StorageSpec>,

    /// Azure Blob storage configuration
    #[serde(skip_serializing_if = "Option::is_none")]
    pub azure: Option<AzureStorageSpec>,

    /// GCS storage configuration
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(schema_with = "gcs_storage_schema")]
    pub gcs: Option<GcsStorageSpec>,
}

fn default_storage_type() -> String {
    "pvc".to_string()
}

/// PVC storage specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PvcStorageSpec {
    /// PVC claim name
    pub claim_name: String,

    /// Sub-path within the PVC
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_path: Option<String>,

    /// Auto-create PVC if not exists
    #[serde(skip_serializing_if = "Option::is_none")]
    pub create: Option<PvcCreateSpec>,
}

/// PVC auto-creation specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PvcCreateSpec {
    /// Enable auto-creation
    #[serde(default)]
    pub enabled: bool,

    /// Storage class name
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_class_name: Option<String>,

    /// Storage size (e.g., "100Gi")
    #[serde(default = "default_pvc_size")]
    pub size: String,

    /// Access modes
    #[serde(default = "default_access_modes")]
    pub access_modes: Vec<String>,
}

fn default_pvc_size() -> String {
    "100Gi".to_string()
}

fn default_access_modes() -> Vec<String> {
    vec!["ReadWriteOnce".to_string()]
}

/// S3 storage specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct S3StorageSpec {
    /// S3 bucket name
    pub bucket: String,

    /// AWS region
    pub region: String,

    /// Custom endpoint (for MinIO, Ceph, etc.)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Force path-style addressing (useful for some S3-compatible endpoints like MinIO)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_style: Option<bool>,

    /// Allow HTTP (insecure) connections to the endpoint (useful for in-cluster MinIO)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_http: Option<bool>,

    /// Path prefix within bucket
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,

    /// Credentials secret reference
    pub credentials_secret: S3CredentialsRef,
}

/// S3 credentials secret reference
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct S3CredentialsRef {
    /// Secret name
    pub name: String,

    /// Access key ID key in secret
    #[serde(default = "default_aws_access_key_id")]
    pub access_key_id_key: String,

    /// Secret access key key in secret
    #[serde(default = "default_aws_secret_access_key")]
    pub secret_access_key_key: String,
}

fn default_aws_access_key_id() -> String {
    "AWS_ACCESS_KEY_ID".to_string()
}

fn default_aws_secret_access_key() -> String {
    "AWS_SECRET_ACCESS_KEY".to_string()
}

/// Azure Blob storage specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AzureStorageSpec {
    /// Container name
    pub container: String,

    /// Storage account name
    pub account_name: String,

    /// Path prefix within container
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,

    /// Custom endpoint URL (for Azure Government, China, or private endpoints)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Use Azure Workload Identity for authentication
    /// When true, the operator uses the pod's federated identity token
    /// to authenticate with Azure Blob Storage (requires AKS with Workload Identity enabled)
    /// This is auto-detected if AZURE_FEDERATED_TOKEN_FILE environment variable is present
    #[serde(default)]
    pub use_workload_identity: bool,

    /// Credentials secret reference for account key authentication
    /// Optional when using Workload Identity or Service Principal
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credentials_secret: Option<AzureCredentialsRef>,

    /// SAS token secret reference for time-limited access
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sas_token_secret: Option<AzureSasTokenRef>,

    /// Service Principal credentials for CI/CD pipelines
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_principal_secret: Option<AzureServicePrincipalRef>,
}

/// Azure credentials secret reference (account key)
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AzureCredentialsRef {
    /// Secret name
    pub name: String,

    /// Account key key in secret
    #[serde(default = "default_azure_account_key")]
    pub account_key_key: String,
}

fn default_azure_account_key() -> String {
    "AZURE_STORAGE_KEY".to_string()
}

/// Azure SAS token secret reference
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AzureSasTokenRef {
    /// Secret name
    pub name: String,

    /// SAS token key in secret
    #[serde(default = "default_azure_sas_token")]
    pub sas_token_key: String,
}

fn default_azure_sas_token() -> String {
    "AZURE_SAS_TOKEN".to_string()
}

/// Azure Service Principal secret reference
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AzureServicePrincipalRef {
    /// Secret name
    pub name: String,

    /// Client ID key in secret
    #[serde(default = "default_azure_client_id")]
    pub client_id_key: String,

    /// Tenant ID key in secret
    #[serde(default = "default_azure_tenant_id")]
    pub tenant_id_key: String,

    /// Client secret key in secret
    #[serde(default = "default_azure_client_secret")]
    pub client_secret_key: String,
}

fn default_azure_client_id() -> String {
    "AZURE_CLIENT_ID".to_string()
}

fn default_azure_tenant_id() -> String {
    "AZURE_TENANT_ID".to_string()
}

fn default_azure_client_secret() -> String {
    "AZURE_CLIENT_SECRET".to_string()
}

/// GCS storage specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GcsStorageSpec {
    /// GCS bucket name
    pub bucket: String,

    /// Path prefix within bucket
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,

    /// Use GKE Workload Identity (Application Default Credentials).
    ///
    /// When true, the operator does not read a service-account JSON secret.
    /// kafka-backup-core then uses its default credential discovery, including
    /// the GCE/GKE metadata server. On GKE, annotate the operator ServiceAccount
    /// with `iam.gke.io/gcp-service-account` and grant that GCP service account
    /// access to the bucket.
    ///
    /// Mutually exclusive with `credentialsSecret`. Defaults to false so a
    /// backup that forgets its secret does not silently use the node identity.
    #[serde(default)]
    pub use_workload_identity: bool,

    /// Credentials secret reference.
    /// Required unless `useWorkloadIdentity` is true.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credentials_secret: Option<GcsCredentialsRef>,
}

impl GcsStorageSpec {
    /// Require an explicit, unambiguous authentication choice on every path.
    pub fn validate_auth(&self) -> crate::error::Result<()> {
        match (
            self.use_workload_identity,
            self.credentials_secret.is_some(),
        ) {
            (true, true) => Err(crate::error::Error::validation(
                "GCS useWorkloadIdentity and credentialsSecret are mutually exclusive",
            )),
            (false, false) => Err(crate::error::Error::validation(
                "GCS credentialsSecret is required unless useWorkloadIdentity is true",
            )),
            _ => Ok(()),
        }
    }
}

/// Apply admission validation wherever the shared storage spec is embedded.
fn gcs_storage_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    let mut schema = <Option<GcsStorageSpec>>::json_schema(generator);
    schema.ensure_object().insert(
        "x-kubernetes-validations".to_string(),
        serde_json::json!([{
            "rule": "(has(self.useWorkloadIdentity) && self.useWorkloadIdentity) != has(self.credentialsSecret)",
            "message": "GCS requires either credentialsSecret or useWorkloadIdentity: true, but not both"
        }]),
    );
    schema
}

/// GCS credentials secret reference
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GcsCredentialsRef {
    /// Secret name
    pub name: String,

    /// Service account JSON key in secret
    #[serde(default = "default_gcs_service_account")]
    pub service_account_json_key: String,
}

fn default_gcs_service_account() -> String {
    "SERVICE_ACCOUNT_JSON".to_string()
}

/// Checkpoint configuration for resumable backups
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointSpec {
    /// Enable checkpointing. A non-continuous backup with checkpointing
    /// enabled writes every run into one backup set named after the resource
    /// (`status.backupId` equals the resource name) and resumes from the
    /// checkpoint the previous run stored, so scheduled runs are incremental.
    /// Set to false (or omit the `checkpoint` block) for standalone full
    /// backups, each in its own timestamped backup set.
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// While a backup runs, its manifest and offset database are synced to
    /// storage every `2 x intervalSecs` seconds (offsets themselves are
    /// checkpointed at the end of every backup cycle). Without a checkpoint
    /// block, or with `enabled: false`, they sync every 30 seconds.
    #[serde(default = "default_checkpoint_interval")]
    pub interval_secs: u64,

    /// Separate checkpoint storage (defaults to backup storage)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage: Option<CheckpointStorageSpec>,
}

fn default_true() -> bool {
    true
}

fn default_checkpoint_interval() -> u64 {
    30
}

/// Checkpoint storage specification
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointStorageSpec {
    /// PVC name for checkpoints
    pub pvc_name: String,

    /// Sub-path within PVC
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_path: Option<String>,
}

/// Rate limiting configuration
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RateLimitingSpec {
    /// Maximum records per second for the whole run, shared by all
    /// partitions (0 = unlimited). Applied to backups since 1.7.0
    #[serde(default)]
    pub records_per_sec: u64,

    /// Maximum bytes per second (each record's encoded size) for the whole
    /// run, shared by all partitions (0 = unlimited). Applied to backups
    /// since 1.7.0
    #[serde(default)]
    pub bytes_per_sec: u64,

    /// Maximum concurrent partitions
    #[serde(default = "default_max_concurrent_partitions")]
    pub max_concurrent_partitions: usize,
}

fn default_max_concurrent_partitions() -> usize {
    4
}

/// Kafka circuit breaker configuration (honoured since kafka-backup-core 0.23).
///
/// Without this block core defaults apply (failure threshold 5, reset timeout
/// 30s, success threshold 2); the field defaults below only fill in a
/// partially specified block.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CircuitBreakerSpec {
    /// Enable circuit breaker
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// Failure threshold before opening circuit
    #[serde(default = "default_failure_threshold")]
    pub failure_threshold: u32,

    /// Time to wait before attempting recovery (seconds)
    #[serde(default = "default_reset_timeout")]
    pub reset_timeout_secs: u64,

    /// Success threshold to close circuit
    #[serde(default = "default_success_threshold")]
    pub success_threshold: u32,

    /// Not used by kafka-backup-core; retained for backwards compatibility
    #[serde(default = "default_operation_timeout")]
    pub operation_timeout_ms: u64,
}

fn default_failure_threshold() -> u32 {
    5
}

fn default_reset_timeout() -> u64 {
    60
}

fn default_success_threshold() -> u32 {
    3
}

fn default_operation_timeout() -> u64 {
    30000
}

/// Metrics configuration for a backup.
///
/// Backups run inside the operator process and every metric family is served
/// from the operator's own endpoint (container port 8080), so there is no
/// per-backup metrics server. Only `enabled` changes behaviour; the remaining
/// fields are retained for backwards compatibility and are ignored.
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MetricsSpec {
    /// Export kafka-backup-core runtime metrics for this backup (lag,
    /// throughput, storage IO, snapshot progress) on the operator's metrics
    /// endpoint (default: true)
    #[serde(default = "default_metrics_enabled")]
    pub enabled: bool,

    /// Ignored: metrics are served on the operator's port, not per backup
    #[serde(default = "default_metrics_port")]
    pub port: u16,

    /// Ignored: metrics are served on the operator's listener
    #[serde(default = "default_metrics_bind_address")]
    pub bind_address: String,

    /// Ignored: metrics are served on the operator's /metrics path
    #[serde(default = "default_metrics_path")]
    pub path: String,

    /// Ignored: core metrics are updated inline as the backup progresses
    #[serde(default = "default_metrics_update_interval")]
    pub update_interval_ms: u64,

    /// Ignored: the cardinality cap is operator-wide, set with the
    /// METRICS_MAX_PARTITION_LABELS environment variable (default: 100)
    #[serde(default = "default_max_partition_labels")]
    pub max_partition_labels: usize,
}

fn default_metrics_enabled() -> bool {
    true
}

fn default_metrics_port() -> u16 {
    9090
}

fn default_metrics_bind_address() -> String {
    "0.0.0.0".to_string()
}

fn default_metrics_path() -> String {
    "/metrics".to_string()
}

fn default_metrics_update_interval() -> u64 {
    500
}

fn default_max_partition_labels() -> usize {
    100
}

/// Retention policy for stored backup sets
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RetentionSpec {
    /// Enable operator-managed retention pruning
    #[serde(default)]
    pub enabled: bool,

    /// Delete backup sets older than this many days
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_age_days: Option<u32>,

    /// Minimum number of newest backup sets to keep
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keep_last: Option<u32>,

    /// Report retention actions without deleting data
    #[serde(default)]
    pub dry_run: bool,
}

/// KafkaBackup status
#[derive(Clone, Debug, Default, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct KafkaBackupStatus {
    /// Current phase (Pending, Running, Completed, Failed)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,

    /// Human-readable message
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,

    /// Last backup timestamp
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_backup_time: Option<DateTime<Utc>>,

    /// Authoritative timestamp of the most recent scheduled tick the operator
    /// has begun processing. Modelled on Kubernetes CronJob's
    /// `.status.lastScheduleTime`. Used as the monotonic anchor in
    /// `should_run_backup` so scheduling is immune to reflector-cache lag
    /// between a tick's `Running` patch and its `Completed` patch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_schedule_time: Option<DateTime<Utc>>,

    /// Next scheduled backup timestamp
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_scheduled_backup: Option<DateTime<Utc>>,

    /// Records processed in current/last backup
    #[serde(skip_serializing_if = "Option::is_none")]
    pub records_processed: Option<u64>,

    /// Bytes processed in current/last backup
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes_processed: Option<u64>,

    /// Segments completed in current/last backup
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segments_completed: Option<u64>,

    /// Whether checkpointing is enabled
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint_enabled: Option<bool>,

    /// Last checkpoint timestamp
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_checkpoint_time: Option<DateTime<Utc>>,

    /// Whether runs of this backup resume one backup set (checkpointing
    /// enabled on a non-continuous backup) rather than each writing a full
    /// backup.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumable: Option<bool>,

    /// Throughput (records per second)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_records_per_sec: Option<f64>,

    /// Throughput (bytes per second)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_bytes_per_sec: Option<f64>,

    /// Backup set written by the last run: the resource name for incremental
    /// backups, `{name}-{YYYYMMDD-HHMMSS}` for full backups.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backup_id: Option<String>,

    /// Last retention pruning timestamp
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_retention_time: Option<DateTime<Utc>>,

    /// Number of backup sets inspected by the last retention run
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention_inspected_backups: Option<u64>,

    /// Number of backup sets eligible for deletion in the last retention run
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention_eligible_backups: Option<u64>,

    /// Number of backup sets deleted by the last retention run
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention_deleted_backups: Option<u64>,

    /// Bytes reclaimed by the last retention run
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention_reclaimed_bytes: Option<u64>,

    /// Whether the last retention run was a dry run
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention_dry_run: Option<bool>,

    /// Last retention error, if pruning failed after a successful backup
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention_error: Option<String>,

    /// Observed generation
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,

    /// Status conditions
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

/// Status condition
#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Condition {
    /// Condition type
    pub type_: String,

    /// Status (True, False, Unknown)
    pub status: String,

    /// Last transition time
    pub last_transition_time: DateTime<Utc>,

    /// Reason for the condition
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,

    /// Human-readable message
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}
