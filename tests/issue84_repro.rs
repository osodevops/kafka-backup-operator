//! Issue #84: building against kafka-backup-core 0.20–0.23.
//!
//! The core bump is a compile-time break (new struct-literal fields), but the
//! behavioural requirements are what these tests pin:
//!
//! - no core deprecation warning on every backup (`offset_storage.s3_key`,
//!   `backup.checkpoint_interval_secs` are ignored since core 0.22);
//! - the offset database keeps the location and sync cadence it had under
//!   0.19.2 (core always used `{backup_id}/offsets.db` and
//!   `backup.sync_interval_secs`; 0.22 starts honouring
//!   `offset_storage.sync_interval_secs`, so a hardcoded value would change it);
//! - `KafkaBackup.spec.onMissingTopic` reaches `BackupOptions::on_missing_topic`;
//! - the existing `spec.circuitBreaker` (a no-op before core 0.23) reaches
//!   `BackupOptions` / `RestoreOptions::circuit_breaker`;
//! - `KafkaRestore.spec.headerPreflight` reaches `RestoreOptions`, the escape
//!   hatch core's 0.20 preflight error points users at;
//! - a Kubernetes client can still be built: core 0.23 pulls in object_store
//!   0.14 -> reqwest 0.13, which compiles rustls' aws-lc-rs backend next to the
//!   ring backend kube and core use, so rustls can no longer pick a
//!   process-default provider and panics unless the operator installs one.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kafka_backup_core::config::{
    BackupOptions, CircuitBreakerSettings, Config, HeaderPreflightMode, OnMissingTopic,
};
use kafka_backup_operator::adapters::{
    build_backup_config, build_restore_config, to_core_backup_config, to_core_restore_config,
    AzureAuthMethod, AzureStorageConfig, GcsStorageConfig, ResolvedBackupConfig,
    ResolvedBackupSource, ResolvedStorage, S3StorageConfig,
};
use kafka_backup_operator::crd::{KafkaBackup, KafkaBackupSpec, KafkaRestore, KafkaRestoreSpec};
use serde_json::json;

const BACKUP_ID: &str = "backup-84";

fn test_client() -> kube::Client {
    kafka_backup_operator::install_crypto_provider();
    kube::Client::try_from(kube::Config::new(
        "http://127.0.0.1".parse().expect("valid URL"),
    ))
    .expect("client can be built without contacting a cluster")
}

#[tokio::test]
async fn kube_client_builds_once_the_crypto_provider_is_installed() {
    kafka_backup_operator::install_crypto_provider();
    // Idempotent: the operator and every test helper may call it.
    kafka_backup_operator::install_crypto_provider();
    assert!(rustls::crypto::CryptoProvider::get_default().is_some());
    kube::Client::try_from(kube::Config::new(
        "https://127.0.0.1:6443".parse().expect("valid URL"),
    ))
    .expect("TLS client config builds");
}

fn merge(mut base: serde_json::Value, overrides: serde_json::Value) -> serde_json::Value {
    base.as_object_mut()
        .unwrap()
        .extend(overrides.as_object().unwrap().clone());
    base
}

fn backup_spec(overrides: serde_json::Value) -> serde_json::Result<KafkaBackupSpec> {
    // Go through serde so the CRD defaults (not struct literals) are exercised.
    serde_json::from_value(merge(
        json!({
            "kafkaCluster": {"bootstrapServers": ["kafka:9092"]},
            "topics": ["orders"],
            "storage": {"storageType": "pvc", "pvc": {"claimName": "backup-pvc"}},
        }),
        overrides,
    ))
}

async fn resolved_backup(overrides: serde_json::Value) -> ResolvedBackupConfig {
    let backup = KafkaBackup {
        metadata: ObjectMeta {
            name: Some("backup-84".to_string()),
            namespace: Some("default".to_string()),
            ..Default::default()
        },
        spec: backup_spec(overrides).expect("spec deserialises"),
        status: None,
    };
    build_backup_config(&backup, &test_client(), "default")
        .await
        .expect("backup config resolves locally")
}

fn core_backup(resolved: &ResolvedBackupConfig) -> Config {
    to_core_backup_config(resolved, BACKUP_ID, None).expect("core config builds")
}

fn registry_oauth_overrides() -> serde_json::Value {
    json!({
        "schemaRegistry": {
            "url": "https://registry.example",
            "auth": {
                "type": "oauth",
                "provider": "registry",
                "target_sr_cluster": "lsrc-test",
                "identity_pool_id": "pool-test"
            }
        },
        "oauth": {
            "providers": {
                "registry": {
                    "tokenEndpointUrl": "https://issuer.example/token",
                    "clientIdFilePath": "/outside/client-id",
                    "clientSecretFilePath": "/outside/client-secret",
                    "clientAuth": "post"
                }
            },
            "cache": {"refresh_fraction": 0.65, "clock_skew": "7s"}
        }
    })
}

#[test]
fn schema_registry_oauth_round_trips_binding_and_provider_settings() {
    let overrides = registry_oauth_overrides();
    for spec in [
        serde_json::to_value(backup_spec(overrides.clone()).unwrap()).unwrap(),
        serde_json::to_value(restore_spec(overrides.clone()).unwrap()).unwrap(),
    ] {
        assert_eq!(
            spec["schemaRegistry"]["auth"],
            overrides["schemaRegistry"]["auth"]
        );
        assert_eq!(spec["oauth"]["cache"], overrides["oauth"]["cache"]);
        for (key, expected) in overrides["oauth"]["providers"]["registry"]
            .as_object()
            .unwrap()
        {
            assert_eq!(&spec["oauth"]["providers"]["registry"][key], expected);
        }
    }
}

#[test]
fn schema_registry_auth_rejects_oauth_provider_and_cache_settings() {
    for field in ["providers", "cache"] {
        let mut overrides = registry_oauth_overrides();
        overrides["schemaRegistry"]["auth"][field] = overrides["oauth"][field].clone();
        assert!(backup_spec(overrides.clone()).is_err(), "{field}");
        assert!(restore_spec(overrides).is_err(), "{field}");
    }
}

#[tokio::test]
async fn backup_and_restore_resolve_oauth_providers_from_spec() {
    let mut overrides = registry_oauth_overrides();
    let credentials = tempfile::tempdir().unwrap();
    let username = credentials.path().join("id");
    let password = credentials.path().join("secret");
    std::fs::write(&username, "test-client").unwrap();
    std::fs::write(&password, "test-secret").unwrap();
    let provider = &mut overrides["oauth"]["providers"]["registry"];
    provider["clientIdFilePath"] = json!(username);
    provider["clientSecretFilePath"] = json!(password);
    let backup = KafkaBackup::new("backup", backup_spec(overrides.clone()).unwrap());
    let restore = KafkaRestore::new("restore", restore_spec(overrides).unwrap());
    let client = test_client();
    let backup = build_backup_config(&backup, &client, "default")
        .await
        .unwrap();
    let restore = build_restore_config(&restore, &client, "default")
        .await
        .unwrap();
    for registry in [backup.schema_registry, restore.schema_registry] {
        let oauth = registry.unwrap().oauth.unwrap();
        let kafka_backup_core::oauth::ProviderConfig::OidcClientCredentials(provider) =
            &oauth.providers["registry"]
        else {
            panic!("expected OIDC credentials");
        };
        assert_eq!(provider.client_id, "test-client");
        assert_eq!(provider.client_secret.expose(), "test-secret");
    }
}

#[tokio::test]
async fn apicurio_backup_uses_mounted_credentials_and_core_settings() {
    let credentials = tempfile::tempdir().unwrap();
    let id = credentials.path().join("id");
    let secret = credentials.path().join("secret");
    std::fs::write(&id, "apicurio-client\n").unwrap();
    std::fs::write(&secret, "test-secret\n").unwrap();
    let mut overrides = json!({
        "schemaRegistry": {"url": "https://confluent.example"},
        "apicurioRegistry": {
            "url": "https://apicurio.example",
            "apiVersion": "v2",
            "auth": {
                "type": "oidc",
                "tokenUrl": "https://keycloak.example/token",
                "clientIdFilePath": id,
                "clientSecretFilePath": secret,
                "scope": "registry"
            },
            "connection": {"max_retries": 0},
            "backupOptions": {
                "groups": ["orders-*"],
                "excludeArtifacts": ["scratch"],
                "includeExport": false,
                "snapshotInterval": {"secs": 42, "nanos": 0}
            }
        }
    });
    let config = core_backup(&resolved_backup(overrides.clone()).await);
    assert!(config.schema_registry.is_some());
    let apicurio = config.apicurio_registry.unwrap();
    assert_eq!(apicurio.api_version.as_str(), "v2");
    let connection = apicurio.connection.as_ref().unwrap();
    assert_eq!(connection.max_retries, 0);
    assert_eq!(connection.rate_limit_rps, 50);
    let backup = apicurio.backup_options();
    assert_eq!(backup.groups, ["orders-*"]);
    assert_eq!(backup.exclude_artifacts, ["scratch"]);
    assert!(!backup.include_export);
    assert_eq!(backup.snapshot_interval_or_default().as_secs(), 42);
    let Some(kafka_backup_core::apicurio_registry::config::ApicurioRegistryAuth::Oidc {
        client_id,
        client_secret,
        scope,
        ..
    }) = apicurio.auth
    else {
        panic!("expected Apicurio OIDC");
    };
    assert_eq!(client_id, "apicurio-client");
    assert_eq!(client_secret.expose(), "test-secret");
    assert_eq!(scope.as_deref(), Some("registry"));

    std::fs::remove_file(secret).unwrap();
    let backup = KafkaBackup::new("backup", backup_spec(overrides.clone()).unwrap());
    let error = build_backup_config(&backup, &test_client(), "default")
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("auth.clientSecretFilePath"),
        "{error}"
    );
    overrides["apicurioRegistry"]["enabled"] = json!(false);
    assert!(resolved_backup(overrides).await.apicurio_registry.is_none());
}

#[tokio::test]
async fn apicurio_restore_maps_routing_and_dry_run_to_core() {
    use kafka_backup_core::registry_restore::{IdPolicy, Provider};

    let spec = restore_spec(json!({
        "apicurioRegistry": {"url": "https://apicurio.example"},
        "registryRestore": {
            "source": "confluent", "destination": "apicurio", "idPolicy": "rewrite",
            "coordinates": [{"sourceGroup": "", "sourceName": "orders",
                             "targetGroup": "sales", "targetName": "orders-v1"}],
            "serializers": {"orders": {
                "key": {"source": {"type": "raw"}, "target": {"type": "raw"}},
                "value": {"source": {"type": "confluent"},
                          "target": {"type": "apicurio", "namespace": "sales", "id_kind": "global", "width": 8}}
            }},
            "dryRun": true
        }
    })).unwrap();
    let restore = KafkaRestore::new("restore", spec);
    let resolved = build_restore_config(&restore, &test_client(), "default")
        .await
        .unwrap();
    let ResolvedBackupSource::Storage { storage, .. } = &resolved.backup_source else {
        panic!("direct storage expected");
    };
    let config = to_core_restore_config(&resolved, BACKUP_ID, storage, None).unwrap();
    assert!(config.restore.unwrap().dry_run);
    assert_eq!(config.apicurio_registry.unwrap().api_version.as_str(), "v3");
    let options = config.registry_restore.unwrap();
    assert_eq!(options.source, Some(Provider::Confluent));
    assert_eq!(options.destination, Some(Provider::Apicurio));
    assert_eq!(options.id_policy, IdPolicy::Rewrite);
    assert_eq!(options.coordinates[0].target_group, "sales");
    assert!(options.serializers.contains_key("orders"));
    assert!(options.dry_run);
}

#[tokio::test]
async fn schema_registry_tls_and_connection_reach_core_for_backup_and_restore() {
    let ca = tempfile::NamedTempFile::new().unwrap();
    let overrides = json!({
        "schemaRegistry": {
            "url": "https://registry.example",
            "tls": {"ca_cert": ca.path()},
            "connection": {
                "timeout_ms": 2000,
                "max_retries": 0,
                "retry_backoff_ms": 250,
                "rate_limit_rps": 12
            }
        }
    });
    let backup = resolved_backup(overrides.clone()).await;
    let restore = KafkaRestore::new("restore", restore_spec(overrides).unwrap());
    let restore = build_restore_config(&restore, &test_client(), "default")
        .await
        .unwrap();

    for resolved in [backup.schema_registry, restore.schema_registry] {
        let registry = resolved.unwrap().registry;
        assert_eq!(registry.tls.unwrap().ca_cert.as_deref(), ca.path().to_str());
        let connection = registry.connection.unwrap();
        assert_eq!(connection.timeout_ms, 2000);
        assert_eq!(connection.max_retries, 0);
        assert_eq!(connection.retry_backoff_ms, 250);
        assert_eq!(connection.rate_limit_rps, 12);
    }
}

#[tokio::test]
async fn schema_registry_backup_options_reach_core() {
    let resolved = resolved_backup(json!({
        "schemaRegistry": {
            "url": "https://registry.example",
            "connection": {"timeout_ms": 2000},
            "backupOptions": {
                "subjects": ["orders-*"],
                "exclude": ["orders-test"],
                "includeSoftDeleted": false,
                "includeVersions": "latest",
                "includeReferences": false,
                "failOnPartial": true,
                "snapshotInterval": {"secs": 42, "nanos": 123}
            }
        }
    }))
    .await;
    let config = core_backup(&resolved);
    let registry = config.schema_registry.unwrap();
    assert_eq!(registry.connection.as_ref().unwrap().timeout_ms, 2000);
    let options = registry.backup_options();
    assert_eq!(options.subjects, ["orders-*"]);
    assert_eq!(options.exclude, ["orders-test"]);
    assert!(!options.include_soft_deleted);
    assert_eq!(
        options.include_versions,
        kafka_backup_core::schema_registry::VersionSelection::Latest
    );
    assert!(!options.include_references);
    assert!(options.fail_on_partial);
    assert_eq!(
        options.snapshot_interval,
        Some(std::time::Duration::new(42, 123))
    );
    assert!(config.oauth.is_none());
}

#[tokio::test]
async fn schema_registry_backup_option_defaults_reach_core() {
    for options in [None, Some(json!({}))] {
        let mut registry = json!({"url": "https://registry.example"});
        if let Some(options) = &options {
            registry["backupOptions"] = options.clone();
        }
        let resolved = resolved_backup(json!({"schemaRegistry": registry})).await;
        let registry = core_backup(&resolved).schema_registry.unwrap();
        assert_eq!(registry.backup.is_some(), options.is_some());
        let options = registry.backup_options();
        assert_eq!(options.subjects, ["*"]);
        assert!(options.exclude.is_empty());
        assert!(options.include_soft_deleted);
        assert_eq!(
            options.include_versions,
            kafka_backup_core::schema_registry::VersionSelection::All
        );
        assert!(options.include_references);
        assert!(!options.fail_on_partial);
        assert!(options.snapshot_interval.is_none());
    }
}

#[test]
fn schema_registry_basic_auth_requires_file_fields_in_both_crds() {
    let mut spec = json!({"schemaRegistry": {
        "url": "https://registry.example",
        "auth": {"type": "basic", "usernameFilePath": "/mount/user", "passwordFilePath": "/mount/password"}
    }});
    assert!(backup_spec(spec.clone()).is_ok());
    assert!(restore_spec(spec.clone()).is_ok());
    for field in ["username", "password"] {
        let mut inline = spec.clone();
        inline["schemaRegistry"]["auth"][field] = json!("inline");
        assert!(backup_spec(inline.clone()).is_err());
        assert!(restore_spec(inline).is_err());
    }
    spec["schemaRegistry"]["auth"] =
        json!({"type": "basic", "username": "inline", "password": "inline"});
    assert!(backup_spec(spec.clone()).is_err());
    assert!(restore_spec(spec).is_err());
}

#[tokio::test]
async fn disabled_schema_registry_never_resolves_oauth() {
    let mut overrides = registry_oauth_overrides();
    overrides["schemaRegistry"]["enabled"] = json!(false);
    let config = core_backup(&resolved_backup(overrides.clone()).await);
    assert!(config.schema_registry.is_none());
    assert!(config.oauth.is_none());

    let restore = KafkaRestore::new("restore", restore_spec(overrides).unwrap());
    let resolved = build_restore_config(&restore, &test_client(), "default")
        .await
        .unwrap();
    assert!(resolved.schema_registry.is_none());
}

#[tokio::test]
async fn backup_rejects_zero_registry_snapshot_interval() {
    let mut backup = KafkaBackup::new(
        "backup",
        backup_spec(json!({
            "continuous": true,
            "schemaRegistry": {"url": "https://registry.example", "backupOptions": {}}
        }))
        .unwrap(),
    );
    backup
        .spec
        .schema_registry
        .as_mut()
        .unwrap()
        .backup_options
        .as_mut()
        .unwrap()
        .snapshot_interval = Some(std::time::Duration::ZERO);
    let error = build_backup_config(&backup, &test_client(), "default")
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("snapshot_interval must be greater than zero"),
        "{error}"
    );
}

#[tokio::test]
async fn restore_registry_options_and_effective_dry_run_reach_core() {
    let restore: KafkaRestore = serde_json::from_value(json!({
        "metadata": {"name": "restore"},
        "spec": {
            "backupRef": {"name": "", "backupId": BACKUP_ID, "storage": {"pvc": {"claimName": "backup-pvc"}}},
            "kafkaCluster": {"bootstrapServers": ["kafka:9092"]},
            "schemaRegistry": {
                "url": "https://target-registry.example",
                "restoreOptions": {
                    "strategy": "into_existing",
                    "rewriteIds": true,
                    "restoreSoftDeleted": false,
                    "restoreGlobalConfig": true,
                    "verify": false,
                    "maxSchemaVersions": 123,
                    "subjectMapping": {"orders": "restored-orders"},
                    "dryRun": true
                }
            }
        }
    }))
    .unwrap();
    kafka_backup_operator::reconcilers::restore::validate(&restore).unwrap();
    let resolved = build_restore_config(&restore, &test_client(), "default")
        .await
        .unwrap();
    let ResolvedBackupSource::Storage { storage, .. } = &resolved.backup_source else {
        panic!("direct storage expected");
    };
    let config = to_core_restore_config(&resolved, BACKUP_ID, storage, None).unwrap();
    assert!(config.restore.unwrap().dry_run);
    let registry = config.schema_registry.unwrap();
    assert_eq!(registry.url, "https://target-registry.example");
    let options = registry.restore_options();
    assert_eq!(
        options.strategy,
        kafka_backup_core::schema_registry::SchemaRestoreStrategy::IntoExisting
    );
    assert!(options.rewrite_ids);
    assert!(!options.restore_soft_deleted);
    assert_eq!(options.restore_global_config, Some(true));
    assert!(!options.verify);
    assert_eq!(options.max_schema_versions, Some(123));
    assert_eq!(options.subject_mapping["orders"], "restored-orders");
    assert!(options.dry_run);
}

#[tokio::test]
async fn exclude_topics_reach_the_core_selection() {
    let core = core_backup(
        &resolved_backup(json!({"topics": ["*"], "excludeTopics": ["metrics", "syslog-*"]})).await,
    );
    let selection = core.source.unwrap().topics;
    assert_eq!(selection.include, vec!["*"]);
    assert_eq!(selection.exclude, vec!["metrics", "syslog-*"]);
}

#[tokio::test]
async fn nothing_is_excluded_by_default() {
    let core = core_backup(&resolved_backup(json!({})).await);
    assert!(core.source.unwrap().topics.exclude.is_empty());
}

/// Core checks literal include entries against the cluster before it applies
/// the exclude list, so a literal that is also excluded would fail the run as
/// "topic not found". The operator drops it from the include list; the glob
/// entries and the exclude list itself are passed through unchanged.
#[tokio::test]
async fn excluded_literal_includes_are_kept_out_of_the_missing_topic_check() {
    let core = core_backup(
        &resolved_backup(json!({
            "topics": ["orders", "ghost", "logs-*"],
            "excludeTopics": ["ghost", "logs-*"],
        }))
        .await,
    );
    let selection = core.source.unwrap().topics;
    assert_eq!(selection.include, vec!["orders", "logs-*"]);
    assert_eq!(selection.exclude, vec!["ghost", "logs-*"]);
}

/// An empty include list means "everything" to core, so the adapter must
/// never produce one even for a selection `validate` would have rejected.
#[tokio::test]
async fn effective_include_list_is_never_empty() {
    let core = core_backup(
        &resolved_backup(json!({"topics": ["orders"], "excludeTopics": ["orders"]})).await,
    );
    assert_eq!(core.source.unwrap().topics.include, vec!["orders"]);
}

#[tokio::test]
async fn operator_backups_exclude_aborted_transactions_by_default() {
    let options = core_backup(&resolved_backup(json!({})).await)
        .backup
        .unwrap();
    assert_eq!(
        options.isolation_level,
        kafka_backup_core::config::IsolationLevel::ReadCommitted
    );
}

fn s3(prefix: Option<&str>) -> ResolvedStorage {
    ResolvedStorage::S3(S3StorageConfig {
        bucket: "backups".to_string(),
        region: "eu-west-2".to_string(),
        endpoint: Some("http://minio.minio:9000".to_string()),
        path_style: true,
        allow_http: true,
        prefix: prefix.map(str::to_string),
        access_key_id: "key".to_string(),
        secret_access_key: "secret".to_string(),
    })
}

/// Every storage backend the operator can hand to the backup engine.
async fn storages() -> Vec<(&'static str, ResolvedStorage)> {
    let pvc = resolved_backup(json!({})).await.storage;
    vec![
        ("pvc", pvc),
        ("s3 with prefix", s3(Some("prod/kafka"))),
        ("s3 without prefix", s3(None)),
        (
            "azure",
            ResolvedStorage::Azure(AzureStorageConfig {
                container: "backups".to_string(),
                account_name: "account".to_string(),
                auth: AzureAuthMethod::AccountKey("key".to_string()),
                prefix: Some("prod".to_string()),
                endpoint: None,
            }),
        ),
        (
            "gcs",
            ResolvedStorage::Gcs(GcsStorageConfig {
                bucket: "backups".to_string(),
                prefix: Some("prod".to_string()),
                service_account_file: Some(std::sync::Arc::new(
                    tempfile::NamedTempFile::new().unwrap(),
                )),
            }),
        ),
    ]
}

#[tokio::test]
async fn backup_config_triggers_no_core_deprecation_warning() {
    for checkpoint in [json!({}), json!({"checkpoint": {"intervalSecs": 45}})] {
        for (label, storage) in storages().await {
            let mut resolved = resolved_backup(checkpoint.clone()).await;
            resolved.storage = storage;
            let warnings = core_backup(&resolved).deprecation_warnings();
            assert!(
                warnings.is_empty(),
                "{label} with {checkpoint}: core would log on every backup: {warnings:?}"
            );
        }
    }
}

#[tokio::test]
async fn offset_database_location_and_sync_cadence_are_left_to_core() {
    for (label, storage) in storages().await {
        let mut resolved = resolved_backup(json!({})).await;
        resolved.storage = storage;
        let offset_storage = core_backup(&resolved)
            .offset_storage
            .expect("operator always configures the offset database");
        // Core stores it at `{backup_id}/offsets.db` under the storage prefix,
        // which is also where 0.19.2 put it — so resumable backups survive the upgrade.
        assert_eq!(offset_storage.s3_key, None, "{label}");
        // `None` keeps the 0.19.2 cadence: the offset database syncs on
        // `backup.sync_interval_secs`, which the CRD checkpoint interval drives.
        assert_eq!(offset_storage.sync_interval_secs, None, "{label}");
    }
}

#[tokio::test]
async fn checkpoint_interval_drives_sync_interval_not_the_deprecated_field() {
    let config = core_backup(
        &resolved_backup(json!({"checkpoint": {"enabled": true, "intervalSecs": 45}})).await,
    );
    let backup = config.backup.expect("backup options");
    assert_eq!(
        backup.checkpoint_interval_secs,
        BackupOptions::default().checkpoint_interval_secs,
        "checkpoint_interval_secs has no effect since core 0.22; leave it at the default"
    );
    assert_eq!(
        backup.sync_interval_secs, 90,
        "unchanged: 2x the checkpoint interval"
    );

    let defaults = core_backup(&resolved_backup(json!({})).await)
        .backup
        .expect("backup options");
    assert_eq!(defaults.sync_interval_secs, 30, "unchanged default");
}

#[tokio::test]
async fn on_missing_topic_defaults_to_fail() {
    let backup = core_backup(&resolved_backup(json!({})).await)
        .backup
        .expect("backup options");
    assert_eq!(backup.on_missing_topic, OnMissingTopic::Fail);
}

#[tokio::test]
async fn on_missing_topic_warn_reaches_core() {
    let backup = core_backup(&resolved_backup(json!({"onMissingTopic": "warn"})).await)
        .backup
        .expect("backup options");
    assert_eq!(backup.on_missing_topic, OnMissingTopic::Warn);
}

#[test]
fn on_missing_topic_rejects_unknown_values() {
    assert!(backup_spec(json!({"onMissingTopic": "ignore"})).is_err());
}

#[tokio::test]
async fn operator_retention_is_not_doubled_by_core_retention() {
    // The operator prunes whole backup sets itself (spec.retention); core 0.21's
    // in-backup segment pruning must stay off.
    let backup =
        core_backup(&resolved_backup(json!({"retention": {"enabled": true, "keepLast": 3}})).await)
            .backup
            .expect("backup options");
    assert!(backup.retention.is_none());
}

fn assert_breaker(actual: &CircuitBreakerSettings, expected: (bool, u32, u64, u32)) {
    assert_eq!(
        (
            actual.enabled,
            actual.failure_threshold,
            actual.reset_timeout_ms,
            actual.success_threshold
        ),
        expected
    );
}

#[tokio::test]
async fn backup_circuit_breaker_spec_reaches_core() {
    let backup = core_backup(
        &resolved_backup(json!({"circuitBreaker": {
            "enabled": false,
            "failureThreshold": 7,
            "resetTimeoutSecs": 12,
            "successThreshold": 4
        }}))
        .await,
    )
    .backup
    .expect("backup options");
    assert_breaker(&backup.circuit_breaker, (false, 7, 12_000, 4));
}

#[tokio::test]
async fn backup_without_circuit_breaker_spec_uses_core_defaults() {
    let backup = core_backup(&resolved_backup(json!({})).await)
        .backup
        .expect("backup options");
    let core = CircuitBreakerSettings::default();
    assert_breaker(
        &backup.circuit_breaker,
        (
            core.enabled,
            core.failure_threshold,
            core.reset_timeout_ms,
            core.success_threshold,
        ),
    );
}

fn restore_spec(overrides: serde_json::Value) -> serde_json::Result<KafkaRestoreSpec> {
    serde_json::from_value(merge(
        json!({
            "backupRef": {"name": "", "backupId": BACKUP_ID, "storage": {
                "storageType": "pvc", "pvc": {"claimName": "backup-pvc"}
            }},
            "kafkaCluster": {"bootstrapServers": ["kafka:9092"]},
            "topics": ["orders"],
        }),
        overrides,
    ))
}

async fn core_restore(overrides: serde_json::Value) -> kafka_backup_core::config::RestoreOptions {
    let restore = KafkaRestore {
        metadata: ObjectMeta {
            name: Some("restore-84".to_string()),
            namespace: Some("default".to_string()),
            ..Default::default()
        },
        spec: restore_spec(overrides).expect("spec deserialises"),
        status: None,
    };
    let resolved = build_restore_config(&restore, &test_client(), "default")
        .await
        .expect("restore config resolves locally");
    let storage = match &resolved.backup_source {
        ResolvedBackupSource::Storage { storage, .. } => storage,
        ResolvedBackupSource::BackupResource { .. } => panic!("expected direct storage ref"),
    };
    to_core_restore_config(&resolved, BACKUP_ID, storage, None)
        .expect("core config builds")
        .restore
        .expect("restore options")
}

#[tokio::test]
async fn restore_circuit_breaker_spec_reaches_core() {
    let restore = core_restore(json!({"circuitBreaker": {
        "failureThreshold": 9,
        "resetTimeoutSecs": 5,
        "successThreshold": 1
    }}))
    .await;
    assert_breaker(&restore.circuit_breaker, (true, 9, 5_000, 1));
}

#[tokio::test]
async fn default_restore_uses_broker_deduplication_and_keeps_ack_opt_outs_valid() {
    assert!(core_restore(json!({})).await.idempotent_producer);
    for acks in [0, 1] {
        let options = core_restore(json!({"produceAcks": acks})).await;
        assert!(!options.idempotent_producer);
        assert_eq!(options.produce_acks, acks);
    }
}

#[tokio::test]
async fn header_preflight_defaults_to_auto() {
    assert_eq!(
        core_restore(json!({})).await.header_preflight,
        HeaderPreflightMode::Auto
    );
}

#[tokio::test]
async fn header_preflight_skip_reaches_core() {
    for (value, expected) in [
        ("auto", HeaderPreflightMode::Auto),
        ("full", HeaderPreflightMode::Full),
        ("skip", HeaderPreflightMode::Skip),
    ] {
        assert_eq!(
            core_restore(json!({"headerPreflight": value}))
                .await
                .header_preflight,
            expected,
            "{value}"
        );
    }
}

#[test]
fn header_preflight_rejects_unknown_values() {
    assert!(restore_spec(json!({"headerPreflight": "off"})).is_err());
}
