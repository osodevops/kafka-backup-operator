//! Typed OAuth providers, broker authentication, and Confluent OAuth bindings.

use kafka_backup_core::{
    config::{KafkaConfig, SaslMechanism, SecurityProtocol},
    oauth::{http::ClientAuth, ProviderConfig},
    schema_registry::SchemaRegistryAuth,
};
use kafka_backup_operator::{
    adapters::{
        build_backup_config, build_kafka_config, build_restore_config, build_validation_config,
        to_core_backup_config, to_core_restore_config, to_core_validation_config, OauthSpec,
        ResolvedBackupConfig,
    },
    crd::{
        KafkaBackup, KafkaBackupSpec, KafkaBackupValidation, KafkaOffsetResetSpec,
        KafkaOffsetRollbackSpec, KafkaRestore, KafkaRestoreSpec,
    },
};
use serde_json::{json, Value};
use std::path::Path;

fn test_client() -> kube::Client {
    kafka_backup_operator::install_crypto_provider();
    kube::Client::try_from(kube::Config::new("http://127.0.0.1".parse().unwrap())).unwrap()
}

fn backup_spec(overrides: Value) -> serde_json::Result<KafkaBackupSpec> {
    let mut spec = json!({
        "kafkaCluster": {"bootstrapServers": ["broker.example:9092"]},
        "topics": ["orders"],
        "storage": {"storageType": "pvc", "pvc": {"claimName": "test-pvc"}}
    });
    spec.as_object_mut()
        .unwrap()
        .extend(overrides.as_object().unwrap().clone());
    serde_json::from_value(spec)
}

fn restore_spec(overrides: Value) -> serde_json::Result<KafkaRestoreSpec> {
    let mut spec = json!({
        "backupRef": {"name": "backup"},
        "kafkaCluster": {"bootstrapServers": ["broker.example:9092"]},
        "topics": ["orders"]
    });
    spec.as_object_mut()
        .unwrap()
        .extend(overrides.as_object().unwrap().clone());
    serde_json::from_value(spec)
}

async fn resolved_backup(overrides: Value) -> kafka_backup_operator::Result<ResolvedBackupConfig> {
    build_backup_config(
        &KafkaBackup::new("backup", backup_spec(overrides).unwrap()),
        &test_client(),
        "default",
    )
    .await
}

fn cluster(protocol: &str) -> Value {
    json!({
        "bootstrapServers": ["broker.example:9092"],
        "securityProtocol": protocol,
        "oauth": {
            "provider": "broker",
            "extensions": {"logicalCluster": "lkc-example", "identityPoolId": "pool-example"}
        }
    })
}

fn providers(root: &Path) -> Value {
    let provider = json!({
        "type": "oidc_client_credentials",
        "tokenEndpointUrl": "https://issuer.example/token",
        "clientIdFilePath": root.join("id"),
        "clientSecretFilePath": root.join("secret"),
        "clientAuth": "post",
        "scope": "events",
        "audience": "kafka",
        "extraParams": {"resource": "events"}
    });
    json!({
        "providers": {
            "broker": provider,
            "registry": provider,
            "unused": {
                "type": "oidc_client_credentials",
                "tokenEndpointUrl": "https://unused.example/token",
                "clientIdFilePath": "/outside/id",
                "clientSecretFilePath": "/outside/secret"
            }
        },
        "cache": {
            "refresh_fraction": 0.65,
            "refresh_before_expiry": "1m 500ms",
            "clock_skew": "7s",
            "min_refresh_interval": "250ms"
        }
    })
}

fn registry_oauth_overrides() -> Value {
    json!({
        "schemaRegistry": {
            "url": "https://registry.example",
            "auth": {
                "type": "oauth", "provider": "registry",
                "target_sr_cluster": "lsrc-test", "identity_pool_id": "pool-test"
            }
        },
        "oauth": providers(Path::new("/outside"))
    })
}

fn assert_installed(kafka: &KafkaConfig) {
    assert!(matches!(
        kafka.security.security_protocol,
        SecurityProtocol::SaslSsl
    ));
    assert!(matches!(
        kafka.security.sasl_mechanism,
        Some(SaslMechanism::OAuthBearer)
    ));
    assert!(kafka.security.sasl_username.is_none());
    assert!(kafka.security.sasl_password.is_none());
    let binding = kafka.security.oauth.as_ref().unwrap();
    assert_eq!(binding.provider, "broker");
    assert_eq!(
        binding.extensions.logical_cluster.as_deref(),
        Some("lkc-example")
    );
    assert_eq!(
        binding.extensions.identity_pool_id.as_deref(),
        Some("pool-example")
    );
    assert_eq!(
        kafka
            .security
            .sasl_mechanism_plugin_factory
            .as_ref()
            .unwrap()
            .mechanism_name(),
        "OAUTHBEARER"
    );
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
async fn invalid_broker_auth_is_rejected_before_resolving_credentials() {
    let oauth = serde_json::from_value(providers(Path::new("/outside"))).unwrap();
    let no_binding = json!({"bootstrapServers": ["broker"], "securityProtocol": "OAUTHBEARER"});
    let mut blank = cluster("SASL_SSL");
    blank["oauth"]["provider"] = json!(" ");
    let mut conflict = cluster("SASL_SSL");
    conflict["saslSecret"] = json!({"name": "unused", "mechanism": "PLAIN"});
    let oauth_secret = json!({
        "bootstrapServers": ["broker"], "securityProtocol": "SASL_SSL",
        "saslSecret": {"name": "unused", "mechanism": "OAUTHBEARER"}
    });
    for (spec, providers, expected) in [
        (no_binding, Some(&oauth), "requires spec.kafkaCluster.oauth"),
        (
            cluster("SASL_SSL"),
            None,
            "not defined in spec.oauth.providers",
        ),
        (
            cluster("SASL_PLAINTEXT"),
            Some(&oauth),
            "requires securityProtocol SASL_SSL",
        ),
        (blank, Some(&oauth), "must not be blank"),
        (conflict, Some(&oauth), "mutually exclusive"),
        (
            oauth_secret,
            Some(&oauth),
            "requires spec.kafkaCluster.oauth",
        ),
    ] {
        let error = build_kafka_config(
            &serde_json::from_value(spec).unwrap(),
            providers,
            &test_client(),
            "default",
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[tokio::test]
async fn mounted_broker_auth_reaches_all_five_client_paths_and_registry_bindings() {
    let client = test_client();
    let mount = tempfile::tempdir().unwrap();
    let oauth_json = providers(mount.path());
    let oauth: OauthSpec = serde_json::from_value(oauth_json.clone()).unwrap();
    let broker_spec = serde_json::from_value(cluster("SASL_SSL")).unwrap();
    let error = build_kafka_config(&broker_spec, Some(&oauth), &client, "test")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("spec.kafkaCluster.oauth"));
    std::fs::write(mount.path().join("id"), "mounted-client\r\n").unwrap();
    std::fs::write(mount.path().join("secret"), "mounted-secret\n").unwrap();
    let backup = resolved_backup(json!({
        "kafkaCluster": cluster("SASL_SSL"), "oauth": oauth_json
    }))
    .await
    .unwrap();
    let core = to_core_backup_config(&backup, "test", None).unwrap();
    assert_installed(core.source.as_ref().unwrap());
    let config = core.oauth.unwrap();
    assert_eq!(config.providers.len(), 1);
    let ProviderConfig::OidcClientCredentials(provider) = &config.providers["broker"] else {
        panic!("expected mounted OIDC provider");
    };
    assert_eq!(provider.client_id, "mounted-client");
    assert_eq!(provider.client_secret.expose(), "mounted-secret");
    assert_eq!(provider.client_auth, ClientAuth::Post);
    assert_eq!(provider.scope.as_deref(), Some("events"));
    assert_eq!(provider.audience.as_deref(), Some("kafka"));
    assert_eq!(provider.extra_params["resource"], "events");
    assert_eq!(config.cache.refresh_fraction, Some(0.65));
    assert_eq!(config.cache.clock_skew.unwrap().as_secs(), 7);
    assert_eq!(
        config.cache.refresh_before_expiry.unwrap(),
        std::time::Duration::from_millis(60_500)
    );
    assert_eq!(
        config.cache.min_refresh_interval.unwrap(),
        std::time::Duration::from_millis(250)
    );
    for registry_provider in ["broker", "registry"] {
        let restore = KafkaRestore::new(
            "test",
            restore_spec(json!({
                "kafkaCluster": cluster("OAUTHBEARER"), "oauth": oauth_json,
                "schemaRegistry": {
                    "url": "https://registry.example",
                    "auth": {"type": "oauth", "provider": registry_provider}
                }
            }))
            .unwrap(),
        );
        let restore = build_restore_config(&restore, &client, "test")
            .await
            .unwrap();
        let core = to_core_restore_config(&restore, "test", &backup.storage, None).unwrap();
        assert_installed(core.target.as_ref().unwrap());
        assert_eq!(
            core.oauth.unwrap().providers.len(),
            if registry_provider == "broker" { 1 } else { 2 }
        );
        let Some(SchemaRegistryAuth::OAuth(binding)) = core.schema_registry.unwrap().auth else {
            panic!("expected registry OAuth");
        };
        assert_eq!(binding.provider, registry_provider);
        assert!(binding.token_source.is_some());
    }
    let validation = KafkaBackupValidation::new(
        "test",
        serde_json::from_value(json!({
            "kafkaCluster": cluster("SASL_SSL"), "oauth": oauth_json,
            "backupRef": {"name": "test"}, "checks": {}
        }))
        .unwrap(),
    );
    let mut validation = build_validation_config(&validation, &client, "test")
        .await
        .unwrap();
    assert_installed(
        &to_core_validation_config(&validation, "test", &backup.storage, None)
            .unwrap()
            .target,
    );
    let reset: KafkaOffsetResetSpec = serde_json::from_value(json!({
        "kafkaCluster": cluster("SASL_SSL"), "oauth": oauth_json,
        "consumerGroups": ["group"], "resetStrategy": "to-earliest", "topics": ["orders"]
    }))
    .unwrap();
    let rollback: KafkaOffsetRollbackSpec = serde_json::from_value(json!({
        "kafkaCluster": cluster("SASL_SSL"), "oauth": oauth_json, "snapshotRef": {"name": "test"}
    }))
    .unwrap();
    for (cluster, oauth) in [
        (reset.kafka_cluster, reset.oauth),
        (rollback.kafka_cluster, rollback.oauth),
    ] {
        validation.kafka = Some(
            build_kafka_config(&cluster, oauth.as_ref(), &client, "test")
                .await
                .unwrap(),
        );
        assert_installed(
            &to_core_validation_config(&validation, "test", &backup.storage, None)
                .unwrap()
                .target,
        );
    }
}

#[tokio::test]
async fn backup_and_restore_resolve_oauth_providers_from_spec() {
    let credentials = tempfile::tempdir().unwrap();
    let id = credentials.path().join("id");
    let secret = credentials.path().join("secret");
    std::fs::write(&id, "test-client\r\n").unwrap();
    std::fs::write(&secret, "test-secret\n").unwrap();
    let mut overrides = registry_oauth_overrides();
    overrides["oauth"] = providers(credentials.path());
    let backup = resolved_backup(overrides.clone()).await.unwrap();
    let restore = build_restore_config(
        &KafkaRestore::new("restore", restore_spec(overrides.clone()).unwrap()),
        &test_client(),
        "default",
    )
    .await
    .unwrap();
    for registry in [backup.schema_registry, restore.schema_registry] {
        let registry = registry.unwrap();
        let oauth = registry.oauth.unwrap();
        assert_eq!(oauth.providers.len(), 1);
        let ProviderConfig::OidcClientCredentials(provider) = &oauth.providers["registry"] else {
            panic!("expected OIDC credentials");
        };
        assert_eq!(provider.client_id, "test-client");
        assert_eq!(provider.client_secret.expose(), "test-secret");
    }
    let backup = resolved_backup(overrides.clone()).await.unwrap();
    let core = to_core_backup_config(&backup, "test", None).unwrap();
    let Some(SchemaRegistryAuth::OAuth(binding)) = core.schema_registry.unwrap().auth else {
        panic!("expected registry OAuth");
    };
    assert_eq!(binding.target_sr_cluster.as_deref(), Some("lsrc-test"));
    assert_eq!(binding.identity_pool_id.as_deref(), Some("pool-test"));
    assert!(binding.token_source.is_some());
    for (path, field, original) in [
        (&id, "clientIdFilePath", "test-client\r\n"),
        (&secret, "clientSecretFilePath", "test-secret\n"),
    ] {
        std::fs::write(path, " \r\n").unwrap();
        let error = resolved_backup(overrides.clone()).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("OAuth {field} is empty")),
            "{error}"
        );
        std::fs::write(path, original).unwrap();
    }
}

#[tokio::test]
async fn oauth_rejects_missing_or_undefined_providers() {
    for oauth in [None, Some(json!({}))] {
        let mut overrides = registry_oauth_overrides();
        if let Some(oauth) = oauth {
            overrides["oauth"] = oauth;
        } else {
            overrides.as_object_mut().unwrap().remove("oauth");
        }
        let error = resolved_backup(overrides).await.unwrap_err();
        assert!(
            error.to_string().contains("spec.oauth.providers"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn disabled_schema_registry_never_resolves_oauth() {
    let mut overrides = registry_oauth_overrides();
    overrides["schemaRegistry"]["enabled"] = json!(false);
    let backup = resolved_backup(overrides.clone()).await.unwrap();
    let core = to_core_backup_config(&backup, "test", None).unwrap();
    assert!(core.schema_registry.is_none());
    assert!(core.oauth.is_none());
    let restore = build_restore_config(
        &KafkaRestore::new("restore", restore_spec(overrides).unwrap()),
        &test_client(),
        "default",
    )
    .await
    .unwrap();
    assert!(restore.schema_registry.is_none());
}

#[tokio::test]
async fn provider_types_map_all_fields_and_preserve_environment_defaults() {
    let files = tempfile::tempdir().unwrap();
    let token = files.path().join("token");
    let expires = files.path().join("expires");
    std::fs::write(&token, "test-token").unwrap();
    std::fs::write(&expires, "4102444800").unwrap();
    for provider in [
        json!({"type": "azure_managed_identity", "resource": "api://events", "scope": "api://events/.default",
            "clientId": "managed-client-id", "endpoint": "http://169.254.169.254/metadata/identity/oauth2/token"}),
        json!({"type": "azure_workload_identity", "scope": "api://events/.default",
            "tenantId": "tenant-id", "clientId": "workload-client-id", "tokenFile": token,
            "authorityHost": "https://login.microsoftonline.com/"}),
        json!({"type": "azure_workload_identity", "scope": "api://events/.default"}),
        json!({"type": "azure_managed_identity", "scope": "api://events/.default"}),
        json!({"type": "file", "path": token, "expiresAtFile": expires}),
        json!({"type": "static", "token": "test-only-token"}),
    ] {
        let backup = resolved_backup(json!({
            "kafkaCluster": cluster("SASL_SSL"), "oauth": {"providers": {"broker": provider}}
        }))
        .await
        .unwrap();
        if provider["type"] != "azure_workload_identity" || provider.get("tenantId").is_some() {
            let core = to_core_backup_config(&backup, "test", None).unwrap();
            assert_installed(core.source.as_ref().unwrap());
        }
        let resolved = &backup.kafka.oauth.unwrap().config.providers["broker"];
        match resolved {
            ProviderConfig::AzureManagedIdentity(config) => {
                assert_eq!(config.resource.as_deref(), provider["resource"].as_str());
                assert_eq!(config.scope.as_deref(), provider["scope"].as_str());
                assert_eq!(config.client_id.as_deref(), provider["clientId"].as_str());
                assert_eq!(config.endpoint.as_deref(), provider["endpoint"].as_str());
            }
            ProviderConfig::AzureWorkloadIdentity(config) => {
                assert_eq!(config.scope, provider["scope"].as_str().unwrap());
                assert_eq!(config.tenant_id.as_deref(), provider["tenantId"].as_str());
                assert_eq!(config.client_id.as_deref(), provider["clientId"].as_str());
                assert_eq!(
                    config.token_file.as_deref(),
                    provider["tokenFile"].as_str().map(Path::new)
                );
                assert_eq!(
                    config.authority_host.as_deref(),
                    provider["authorityHost"].as_str()
                );
            }
            ProviderConfig::File(config) => {
                assert_eq!(config.path, token);
                assert_eq!(config.expires_at_file.as_ref(), Some(&expires));
            }
            ProviderConfig::Static(config) => {
                assert_eq!(config.token.expose(), "test-only-token");
                assert!(!format!("{config:?}").contains("test-only-token"));
            }
            ProviderConfig::OidcClientCredentials(_) => panic!("wrong provider variant"),
        }
    }
}

#[test]
fn provider_deserialization_rejects_missing_unknown_or_mismatched_fields() {
    for provider in [
        json!({"clientIdFilePath": "/id", "clientSecretFilePath": "/secret"}),
        json!({"type": "not_supported"}),
        json!({"type": "file"}),
        json!({"type": "static"}),
        json!({"type": "azure_workload_identity"}),
        json!({"type": "azure_managed_identity", "clientSecretFilePath": "/secret"}),
        json!({"type": "file", "path": "/token", "scope": "wrong"}),
    ] {
        assert!(
            serde_json::from_value::<OauthSpec>(json!({"providers": {"test": provider}})).is_err(),
            "{provider}"
        );
    }
}

#[tokio::test]
async fn selected_provider_rejects_invalid_file_paths() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("token"), "test-token").unwrap();
    for provider in [
        json!({"type": "file", "path": "relative"}),
        json!({"type": "file", "path": directory.path()}),
        json!({"type": "file", "path": directory.path().join("missing")}),
        json!({"type": "file", "path": directory.path().join("token"), "expiresAtFile": "relative"}),
        json!({"type": "azure_workload_identity", "scope": "events", "tokenFile": "relative"}),
    ] {
        assert!(
            resolved_backup(json!({
                "kafkaCluster": cluster("SASL_SSL"), "oauth": {"providers": {"broker": provider}}
            }))
            .await
            .is_err(),
            "{provider}"
        );
    }
}

#[tokio::test]
async fn oidc_discovery_and_optional_tls_fields_reach_core_unchanged() {
    let files = tempfile::tempdir().unwrap();
    let id = files.path().join("id");
    let secret = files.path().join("secret");
    let ca = files.path().join("ca.pem");
    std::fs::write(&id, "client").unwrap();
    std::fs::write(&secret, "secret").unwrap();
    std::fs::write(&ca, "test-ca").unwrap();
    let backup = resolved_backup(json!({
        "kafkaCluster": cluster("SASL_SSL"),
        "oauth": {"providers": {"broker": {
            "type": "oidc_client_credentials", "issuer": "http://issuer.test",
            "clientIdFilePath": id, "clientSecretFilePath": secret,
            "caCert": ca, "allowInsecureHttp": true
        }}}
    }))
    .await
    .unwrap();
    let config = backup.kafka.oauth.unwrap().config;
    let ProviderConfig::OidcClientCredentials(provider) = &config.providers["broker"] else {
        panic!("expected client credentials");
    };
    assert!(provider.token_endpoint_url.is_none());
    assert_eq!(provider.issuer.as_deref(), Some("http://issuer.test"));
    assert_eq!(provider.ca_cert.as_ref(), Some(&ca));
    assert!(provider.allow_insecure_http);
    assert_eq!(provider.client_auth, ClientAuth::Basic);
}

#[test]
fn all_resource_schemas_expose_typed_oauth_without_requiring_it() {
    let crds = kafka_backup_operator::crd::generate_crds();
    for text in crds {
        let crd: Value = serde_saphyr::from_str(&text).unwrap();
        let kind = crd["spec"]["names"]["kind"].as_str().unwrap();
        let spec = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"];
        for schema in [spec, &spec["properties"]["kafkaCluster"]] {
            assert!(
                !schema["required"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("oauth")),
                "{kind}"
            );
        }
        let cluster = &spec["properties"]["kafkaCluster"];
        assert!(cluster["x-kubernetes-validations"].as_array().unwrap().iter().any(|v|
            v["rule"] == "!has(self.securityProtocol) || self.securityProtocol.lowerAscii() != 'oauthbearer' || has(self.oauth)"));
        let binding = &cluster["properties"]["oauth"];
        assert_eq!(binding["required"], json!(["provider"]));
        for field in ["logicalCluster", "identityPoolId"] {
            assert_eq!(
                binding["properties"]["extensions"]["properties"][field]["type"],
                "string"
            );
        }
        let oauth = &spec["properties"]["oauth"]["properties"];
        assert_eq!(oauth["cache"]["x-kubernetes-preserve-unknown-fields"], true);
        let provider = &oauth["providers"]["additionalProperties"];
        assert_eq!(provider["required"], json!(["type"]), "{kind}");
        assert_eq!(
            provider["properties"]["type"]["enum"],
            json!([
                "oidc_client_credentials",
                "azure_managed_identity",
                "azure_workload_identity",
                "file",
                "static"
            ])
        );
        for field in [
            "clientIdFilePath",
            "clientSecretFilePath",
            "tokenFile",
            "path",
            "expiresAtFile",
        ] {
            assert_eq!(provider["properties"][field]["pattern"], "^/.+");
        }
        assert_eq!(
            provider["properties"]["clientAuth"]["enum"],
            json!(["basic", "post"])
        );
        let rules = provider["x-kubernetes-validations"].as_array().unwrap();
        for variant in [
            "oidc_client_credentials",
            "azure_managed_identity",
            "azure_workload_identity",
            "file",
            "static",
        ] {
            assert!(
                rules.iter().any(|v| v["rule"]
                    .as_str()
                    .unwrap()
                    .starts_with(&format!("self.type == '{variant}' ?"))),
                "{kind}: {variant}"
            );
        }
    }
}
