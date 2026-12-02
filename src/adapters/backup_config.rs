//! Backup configuration adapter
//!
//! Converts KafkaBackup CRD spec to kafka-backup-core configuration.

use kafka_backup_core::{
    oauth::OauthConfig,
    schema_registry::{SchemaBackupOptions, SchemaRegistryConfig, VersionSelection},
};
use kube::Client;

use crate::adapters::SchemaVersionSelection;
use crate::crd::{
    CheckpointSpec, CircuitBreakerSpec, KafkaBackup, KafkaBackupSpec, KafkaClusterSpec,
    KafkaConnectionSpec, MetricsSpec, OnMissingTopicPolicy, RateLimitingSpec,
};
use crate::error::{Error, Result};

use super::oauth::{OauthClusterBinding, OauthSpec};
use super::schema_registry::{resolve_registry, ResolvedRegistryConfig};
use super::secrets::{get_sasl_credentials, get_tls_credentials_split, TlsCredentials};
use super::storage_config::{build_storage_config, ResolvedStorage};

/// Fully resolved backup configuration
#[derive(Debug, Clone)]
pub struct ResolvedBackupConfig {
    pub schema_registry: Option<ResolvedRegistryConfig>,
    pub apicurio_registry: Option<kafka_backup_core::apicurio_registry::ApicurioRegistryConfig>,
    /// Kafka cluster configuration
    pub kafka: ResolvedKafkaConfig,
    /// Topics to backup
    pub topics: Vec<String>,
    /// Topics to leave out
    pub exclude_topics: Vec<String>,
    /// Storage configuration
    pub storage: ResolvedStorage,
    /// Compression settings
    pub compression: CompressionConfig,
    /// Checkpoint settings
    pub checkpoint: Option<ResolvedCheckpointConfig>,
    /// Rate limiting settings
    pub rate_limiting: Option<ResolvedRateLimitingConfig>,
    /// Circuit breaker settings
    pub circuit_breaker: Option<ResolvedCircuitBreakerConfig>,
    /// Metrics settings
    pub metrics: Option<ResolvedMetricsConfig>,
    /// Backup segment and mode settings
    pub backup_options: ResolvedBackupOptionsConfig,
}

/// Resolved Kafka cluster configuration with credentials
#[derive(Debug, Clone)]
pub struct ResolvedKafkaConfig {
    pub bootstrap_servers: Vec<String>,
    pub security_protocol: String,
    pub tls: Option<TlsCredentials>,
    pub sasl: Option<SaslCredentials>,
    pub oauth: Option<ResolvedBrokerOauth>,
    pub connection: ResolvedKafkaConnectionConfig,
}

#[derive(Debug, Clone)]
pub struct ResolvedBrokerOauth {
    pub binding: OauthClusterBinding,
    pub config: OauthConfig,
}

/// Resolved Kafka connection tuning
#[derive(Debug, Clone)]
pub struct ResolvedKafkaConnectionConfig {
    pub tcp_keepalive: bool,
    pub keepalive_time_secs: u64,
    pub keepalive_interval_secs: u64,
    pub tcp_nodelay: bool,
    pub connections_per_broker: usize,
    pub produce_api_version: Option<i16>,
    pub fetch_max_wait_ms: i32,
}

impl Default for ResolvedKafkaConnectionConfig {
    fn default() -> Self {
        Self {
            tcp_keepalive: true,
            keepalive_time_secs: 60,
            keepalive_interval_secs: 20,
            tcp_nodelay: true,
            connections_per_broker: 4,
            produce_api_version: None,
            fetch_max_wait_ms: 500,
        }
    }
}

/// SASL credentials
#[derive(Debug, Clone)]
pub struct SaslCredentials {
    pub mechanism: String,
    pub username: String,
    pub password: String,
}

/// Compression configuration
#[derive(Debug, Clone)]
pub struct CompressionConfig {
    pub algorithm: String,
    pub level: i32,
}

/// Resolved checkpoint configuration
#[derive(Debug, Clone)]
pub struct ResolvedCheckpointConfig {
    pub enabled: bool,
    pub interval_secs: u64,
    pub storage_path: Option<String>,
}

/// Resolved rate limiting configuration
#[derive(Debug, Clone)]
pub struct ResolvedRateLimitingConfig {
    pub records_per_sec: u64,
    pub bytes_per_sec: u64,
    pub max_concurrent_partitions: usize,
}

/// Resolved circuit breaker configuration
#[derive(Debug, Clone)]
pub struct ResolvedCircuitBreakerConfig {
    pub enabled: bool,
    pub failure_threshold: u32,
    pub reset_timeout_secs: u64,
    pub success_threshold: u32,
    pub operation_timeout_ms: u64,
}

/// Resolved metrics configuration
#[derive(Debug, Clone)]
pub struct ResolvedMetricsConfig {
    pub enabled: bool,
    pub port: u16,
    pub bind_address: String,
    pub path: String,
    pub update_interval_ms: u64,
    pub max_partition_labels: usize,
}

/// Resolved backup behavior and tuning options
#[derive(Debug, Clone)]
pub struct ResolvedBackupOptionsConfig {
    pub segment_max_bytes: u64,
    pub segment_max_interval_ms: u64,
    pub continuous: bool,
    pub stop_at_current_offsets: bool,
    pub include_offset_headers: bool,
    pub source_cluster_id: Option<String>,
    pub poll_interval_ms: u64,
    pub empty_fetch_retry_secs: u64,
    pub consumer_group_snapshot: bool,
    pub on_missing_topic: OnMissingTopicPolicy,
}

pub(crate) async fn resolve_backup_registry(
    spec: &KafkaBackupSpec,
) -> Result<Option<ResolvedRegistryConfig>> {
    let Some(section) = spec.schema_registry.as_ref().filter(|s| s.enabled) else {
        return Ok(None);
    };
    let mut registry = SchemaRegistryConfig::new(&section.url);
    registry.tls = section.tls.as_ref().map(Into::into);
    registry.connection = section.connection.as_ref().map(Into::into);
    registry.backup = section
        .backup_options
        .as_ref()
        .map(|options| SchemaBackupOptions {
            subjects: options.subjects.clone(),
            exclude: options.exclude.clone(),
            include_soft_deleted: options.include_soft_deleted,
            include_versions: match options.include_versions {
                SchemaVersionSelection::All => VersionSelection::All,
                SchemaVersionSelection::Latest => VersionSelection::Latest,
            },
            include_references: options.include_references,
            fail_on_partial: options.fail_on_partial,
            snapshot_interval: options.snapshot_interval,
        });
    if registry
        .backup_options()
        .snapshot_interval_or_default()
        .is_zero()
    {
        return Err(Error::config(
            "Schema Registry snapshot_interval must be greater than zero",
        ));
    }
    resolve_registry(registry, section.auth.as_ref(), spec.oauth.as_ref())
        .await
        .map(Some)
}

/// Build fully resolved backup configuration from CRD
pub async fn build_backup_config(
    backup: &KafkaBackup,
    client: &Client,
    namespace: &str,
) -> Result<ResolvedBackupConfig> {
    // Resolve Kafka configuration
    let kafka = build_kafka_config(
        &backup.spec.kafka_cluster,
        backup.spec.oauth.as_ref(),
        client,
        namespace,
    )
    .await?;

    let schema_registry = resolve_backup_registry(&backup.spec).await?;
    let apicurio = backup.spec.apicurio_registry.as_ref();
    let apicurio_registry = super::apicurio_registry::resolve_apicurio(
        apicurio.map(|spec| &spec.registry),
        apicurio.and_then(|spec| spec.backup_options.as_ref()),
    )
    .await?;

    // Resolve storage configuration
    let storage = build_storage_config(&backup.spec.storage, client, namespace).await?;

    // Build compression config
    let compression = CompressionConfig {
        algorithm: backup.spec.compression.clone(),
        level: backup.spec.compression_level,
    };

    // Build checkpoint config
    let checkpoint = backup.spec.checkpoint.as_ref().map(build_checkpoint_config);

    // Build rate limiting config
    let rate_limiting = backup
        .spec
        .rate_limiting
        .as_ref()
        .map(build_rate_limiting_config);

    // Build circuit breaker config
    let circuit_breaker = backup
        .spec
        .circuit_breaker
        .as_ref()
        .map(build_circuit_breaker_config);

    // Build metrics config
    let metrics = backup.spec.metrics.as_ref().map(build_metrics_config);

    let backup_options = ResolvedBackupOptionsConfig {
        segment_max_bytes: backup.spec.segment_max_bytes,
        segment_max_interval_ms: backup.spec.segment_max_interval_ms,
        continuous: backup.spec.continuous,
        stop_at_current_offsets: backup.spec.stop_at_current_offsets,
        include_offset_headers: backup.spec.include_offset_headers,
        source_cluster_id: backup.spec.source_cluster_id.clone(),
        poll_interval_ms: backup.spec.poll_interval_ms,
        empty_fetch_retry_secs: backup.spec.empty_fetch_retry_secs,
        consumer_group_snapshot: backup.spec.consumer_group_snapshot,
        on_missing_topic: backup.spec.on_missing_topic,
    };

    Ok(ResolvedBackupConfig {
        schema_registry,
        apicurio_registry,
        kafka,
        topics: backup.spec.topics.clone(),
        exclude_topics: backup.spec.exclude_topics.clone(),
        storage,
        compression,
        checkpoint,
        rate_limiting,
        circuit_breaker,
        metrics,
        backup_options,
    })
}

/// Build Kafka cluster configuration with resolved credentials
pub(crate) fn validate_kafka_auth(
    kafka: &KafkaClusterSpec,
    oauth: Option<&OauthSpec>,
) -> Result<()> {
    let protocol = kafka.security_protocol.to_ascii_uppercase();
    if let Some(binding) = &kafka.oauth {
        if !matches!(protocol.as_str(), "SASL_SSL" | "OAUTHBEARER") {
            return Err(Error::validation(
                "spec.kafkaCluster.oauth requires securityProtocol SASL_SSL or OAUTHBEARER (TLS)",
            ));
        }
        if kafka.sasl_secret.is_some() {
            return Err(Error::validation(
                "spec.kafkaCluster.oauth and spec.kafkaCluster.saslSecret are mutually exclusive",
            ));
        }
        if binding.provider.trim().is_empty() {
            return Err(Error::validation(
                "spec.kafkaCluster.oauth.provider must not be blank",
            ));
        }
        binding.extensions.to_map().map_err(|err| {
            Error::validation(format!("Invalid spec.kafkaCluster.oauth.extensions: {err}"))
        })?;
        if !oauth.is_some_and(|spec| spec.providers.contains_key(&binding.provider)) {
            return Err(Error::validation(format!(
                "spec.kafkaCluster.oauth.provider '{}' is not defined in spec.oauth.providers",
                binding.provider
            )));
        }
    } else {
        if protocol == "OAUTHBEARER"
            || kafka
                .sasl_secret
                .as_ref()
                .is_some_and(|sasl| sasl.mechanism.eq_ignore_ascii_case("OAUTHBEARER"))
        {
            return Err(Error::validation(
                "OAUTHBEARER requires spec.kafkaCluster.oauth, not spec.kafkaCluster.saslSecret",
            ));
        }
        if matches!(protocol.as_str(), "SSL" | "SASL_SSL")
            && kafka.tls_secret.is_none()
            && kafka.ca_secret.is_none()
        {
            return Err(Error::validation(
                "securityProtocol SSL/SASL_SSL requires either tlsSecret or caSecret to be configured",
            ));
        }
    }
    Ok(())
}

pub async fn build_kafka_config(
    kafka: &KafkaClusterSpec,
    oauth: Option<&OauthSpec>,
    client: &Client,
    namespace: &str,
) -> Result<ResolvedKafkaConfig> {
    validate_kafka_auth(kafka, oauth)?;
    let oauth = match (&kafka.oauth, oauth) {
        (Some(binding), Some(spec)) => Some(ResolvedBrokerOauth {
            binding: binding.clone(),
            config: spec
                .resolve_provider(&binding.provider)
                .await
                .map_err(|err| Error::config(format!("spec.kafkaCluster.oauth: {err}")))?,
        }),
        _ => None,
    };
    // Resolve TLS credentials if configured
    let has_tls = kafka.tls_secret.is_some();
    let has_ca = kafka.ca_secret.is_some();
    let tls = if has_tls || has_ca {
        Some(
            get_tls_credentials_split(
                client,
                namespace,
                kafka.tls_secret.as_ref().map(|t| t.name.as_str()),
                kafka
                    .tls_secret
                    .as_ref()
                    .map(|t| t.ca_key.as_str())
                    .unwrap_or("ca.crt"),
                kafka
                    .tls_secret
                    .as_ref()
                    .and_then(|t| t.cert_key.as_deref()),
                kafka.tls_secret.as_ref().and_then(|t| t.key_key.as_deref()),
                kafka.ca_secret.as_ref().map(|c| c.name.as_str()),
                kafka.ca_secret.as_ref().map(|c| c.ca_key.as_str()),
            )
            .await?,
        )
    } else {
        None
    };

    // Resolve SASL credentials if configured
    let sasl = if let Some(sasl_ref) = &kafka.sasl_secret {
        let (username, password) = get_sasl_credentials(
            client,
            namespace,
            &sasl_ref.name,
            &sasl_ref.username_key,
            &sasl_ref.password_key,
        )
        .await?;

        Some(SaslCredentials {
            mechanism: sasl_ref.mechanism.clone(),
            username,
            password,
        })
    } else {
        None
    };

    Ok(ResolvedKafkaConfig {
        bootstrap_servers: kafka.bootstrap_servers.clone(),
        security_protocol: kafka.security_protocol.clone(),
        tls,
        sasl,
        oauth,
        connection: kafka
            .connection
            .as_ref()
            .map(build_connection_config)
            .unwrap_or_default(),
    })
}

fn build_connection_config(connection: &KafkaConnectionSpec) -> ResolvedKafkaConnectionConfig {
    ResolvedKafkaConnectionConfig {
        tcp_keepalive: connection.tcp_keepalive,
        keepalive_time_secs: connection.keepalive_time_secs,
        keepalive_interval_secs: connection.keepalive_interval_secs,
        tcp_nodelay: connection.tcp_nodelay,
        connections_per_broker: connection.connections_per_broker,
        produce_api_version: connection.produce_api_version,
        fetch_max_wait_ms: connection.fetch_max_wait_ms,
    }
}

fn build_checkpoint_config(checkpoint: &CheckpointSpec) -> ResolvedCheckpointConfig {
    let storage_path = checkpoint.storage.as_ref().map(|s| {
        let base = format!("/checkpoints/{}", s.pvc_name);
        match &s.sub_path {
            Some(sub) => format!("{}/{}", base, sub),
            None => base,
        }
    });

    ResolvedCheckpointConfig {
        enabled: checkpoint.enabled,
        interval_secs: checkpoint.interval_secs,
        storage_path,
    }
}

fn build_rate_limiting_config(rate_limiting: &RateLimitingSpec) -> ResolvedRateLimitingConfig {
    ResolvedRateLimitingConfig {
        records_per_sec: rate_limiting.records_per_sec,
        bytes_per_sec: rate_limiting.bytes_per_sec,
        max_concurrent_partitions: rate_limiting.max_concurrent_partitions,
    }
}

fn build_circuit_breaker_config(
    circuit_breaker: &CircuitBreakerSpec,
) -> ResolvedCircuitBreakerConfig {
    ResolvedCircuitBreakerConfig {
        enabled: circuit_breaker.enabled,
        failure_threshold: circuit_breaker.failure_threshold,
        reset_timeout_secs: circuit_breaker.reset_timeout_secs,
        success_threshold: circuit_breaker.success_threshold,
        operation_timeout_ms: circuit_breaker.operation_timeout_ms,
    }
}

fn build_metrics_config(metrics: &MetricsSpec) -> ResolvedMetricsConfig {
    ResolvedMetricsConfig {
        enabled: metrics.enabled,
        port: metrics.port,
        bind_address: metrics.bind_address.clone(),
        path: metrics.path.clone(),
        update_interval_ms: metrics.update_interval_ms,
        max_partition_labels: metrics.max_partition_labels,
    }
}

#[cfg(test)]
mod produce_api_version_tests {
    use super::*;

    fn connection(spec: serde_json::Value) -> ResolvedKafkaConnectionConfig {
        build_connection_config(&serde_json::from_value(spec).unwrap())
    }

    #[test]
    fn unset_by_default() {
        assert_eq!(
            ResolvedKafkaConnectionConfig::default().produce_api_version,
            None
        );
        assert_eq!(connection(serde_json::json!({})).produce_api_version, None);
    }

    /// The CRD schema must reject at admission exactly what core rejects at
    /// validation, so the range is read from core rather than duplicated.
    #[test]
    fn crd_schema_range_matches_core() {
        use kube::CustomResourceExt;
        let crd = serde_json::to_value(crate::crd::KafkaBackup::crd()).unwrap();
        let field = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]
            ["properties"]["kafkaCluster"]["properties"]["connection"]["properties"]
            ["produceApiVersion"];
        let range = kafka_backup_core::config::PRODUCE_API_VERSIONS;
        assert_eq!(
            field["minimum"].as_f64(),
            Some(*range.start() as f64),
            "{field}"
        );
        assert_eq!(
            field["maximum"].as_f64(),
            Some(*range.end() as f64),
            "{field}"
        );
    }

    #[test]
    fn spec_value_reaches_core_config() {
        let resolved = ResolvedKafkaConfig {
            bootstrap_servers: vec!["broker:9092".to_string()],
            security_protocol: "PLAINTEXT".to_string(),
            tls: None,
            sasl: None,
            oauth: None,
            connection: connection(serde_json::json!({ "produceApiVersion": 7 })),
        };
        let core = crate::adapters::core_integration::to_core_connection_config(&resolved);
        assert_eq!(core.produce_api_version, Some(7));
    }
}
