//! Integration tests for Confluent Schema Registry and Apicurio Registry configuration.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kafka_backup_core::config::Config;
use kafka_backup_operator::adapters::{
    build_backup_config, build_restore_config, to_core_backup_config, to_core_restore_config,
    ResolvedBackupConfig, ResolvedBackupSource,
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
                "snapshotInterval": "42s"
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
                "snapshotInterval": "42s 123ns"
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

#[tokio::test]
async fn registry_snapshot_duration_strings_round_trip_and_reach_core() {
    use std::time::Duration;

    for field in ["schemaRegistry", "apicurioRegistry"] {
        for (text, expected) in [
            ("15m", Duration::from_secs(900)),
            ("1h 30m", Duration::from_secs(5400)),
            ("500ms", Duration::from_millis(500)),
            ("42s 123ns", Duration::new(42, 123)),
        ] {
            let spec = backup_spec(json!({
                field: {
                    "url": "https://registry.example",
                    "backupOptions": {"snapshotInterval": text}
                }
            }))
            .unwrap();
            let encoded = serde_json::to_value(&spec).unwrap();
            assert!(encoded[field]["backupOptions"]["snapshotInterval"].is_string());
            let decoded: KafkaBackupSpec = serde_json::from_value(encoded.clone()).unwrap();
            assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);

            let config = core_backup(&resolved_backup(encoded).await);
            let actual = if field == "schemaRegistry" {
                config
                    .schema_registry
                    .unwrap()
                    .backup_options()
                    .snapshot_interval
            } else {
                config
                    .apicurio_registry
                    .unwrap()
                    .backup_options()
                    .snapshot_interval
            };
            assert_eq!(actual, Some(expected), "{field}: {text}");
        }
        for interval in [None, Some(json!(null))] {
            let mut options = json!({});
            if let Some(interval) = interval {
                options["snapshotInterval"] = interval;
            }
            let spec =
                json!({field: {"url": "https://registry.example", "backupOptions": options}});
            let encoded = serde_json::to_value(backup_spec(spec).unwrap()).unwrap();
            assert!(encoded[field]["backupOptions"]
                .get("snapshotInterval")
                .is_none());
            let config = core_backup(&resolved_backup(encoded).await);
            let cadence = if field == "schemaRegistry" {
                config
                    .schema_registry
                    .unwrap()
                    .backup_options()
                    .snapshot_interval_or_default()
            } else {
                config
                    .apicurio_registry
                    .unwrap()
                    .backup_options()
                    .snapshot_interval_or_default()
            };
            assert_eq!(cadence, Duration::from_secs(900), "{field}");
        }
    }
}

#[test]
fn registry_snapshot_intervals_reject_nonpositive_or_non_string_durations() {
    for field in ["schemaRegistry", "apicurioRegistry"] {
        for invalid in [
            json!("0s"),
            json!("-1s"),
            json!(""),
            json!("not a duration"),
            json!("18446744073709551616s"),
            json!({"secs": 900, "nanos": 0}),
            json!(900),
        ] {
            assert!(
                backup_spec(json!({
                    field: {
                        "url": "https://registry.example",
                        "backupOptions": {"snapshotInterval": invalid}
                    }
                }))
                .is_err(),
                "{field} accepted {invalid}"
            );
        }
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
