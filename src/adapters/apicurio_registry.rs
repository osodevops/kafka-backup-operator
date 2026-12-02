//! Apicurio Registry adapter for the Kafka Backup Operator.
//!
//! Handles resolution of Apicurio Registry specific configuration.

use kafka_backup_core::{
    apicurio_registry::config::{
        ApicurioApiVersion, ApicurioBackupOptions, ApicurioConnectionConfig, ApicurioRegistryAuth,
        ApicurioRegistryConfig, ApicurioRegistryTls,
    },
    oauth::Secret,
    registry_restore::{wire::TopicProfile, CoordinateMapping, IdPolicy, Provider, RestoreConfig},
    schema_registry::VersionSelection,
};
use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path, time::Duration};

use crate::{
    adapters::{SchemaRegistryTls, SchemaVersionSelection},
    crd::default_true,
    Error, Result,
};

use super::oauth::{read_credential_file, validate_credential_file};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ApicurioVersion {
    V2,
    #[default]
    V3,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApicurioRegistrySpec {
    pub url: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub api_version: ApicurioVersion,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(schema_with = "auth_schema")]
    pub auth: Option<ApicurioAuthSpec>,
    pub tls: Option<SchemaRegistryTls>,
    pub connection: Option<ApicurioConnectionSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApicurioBackupSpec {
    #[serde(flatten)]
    pub registry: ApicurioRegistrySpec,
    pub backup_options: Option<ApicurioBackupOptionsSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "lowercase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum ApicurioAuthSpec {
    None,
    Basic {
        username_file_path: String,
        password_file_path: String,
    },
    #[serde(rename = "mtls")]
    MutualTls {
        #[serde(rename = "client_cert")]
        client_cert: String,
        #[serde(rename = "client_key")]
        client_key: String,
        #[serde(rename = "ca_cert")]
        ca_cert: Option<String>,
    },
    Oidc {
        token_url: String,
        client_id_file_path: String,
        client_secret_file_path: String,
        scope: Option<String>,
    },
}

fn auth_schema(_: &mut SchemaGenerator) -> Schema {
    schemars::json_schema!({
        "type": "object",
        "required": ["type"],
        "properties": {
            "type": {"type": "string", "enum": ["none", "basic", "mtls", "oidc"]},
            "usernameFilePath": {"type": "string", "pattern": "^/.+"},
            "passwordFilePath": {"type": "string", "pattern": "^/.+"},
            "client_cert": {"type": "string", "pattern": "^/.+"},
            "client_key": {"type": "string", "pattern": "^/.+"},
            "ca_cert": {"type": "string", "pattern": "^/.+", "nullable": true},
            "tokenUrl": {"type": "string"},
            "clientIdFilePath": {"type": "string", "pattern": "^/.+"},
            "clientSecretFilePath": {"type": "string", "pattern": "^/.+"},
            "scope": {"type": "string", "nullable": true}
        },
        "x-kubernetes-validations": [
            {"rule": "self.type == 'basic' ? has(self.usernameFilePath) && has(self.passwordFilePath) : !has(self.usernameFilePath) && !has(self.passwordFilePath)", "message": "Basic authentication requires usernameFilePath and passwordFilePath"},
            {"rule": "self.type == 'mtls' ? has(self.client_cert) && has(self.client_key) : !has(self.client_cert) && !has(self.client_key) && !has(self.ca_cert)", "message": "mTLS authentication requires client_cert and client_key"},
            {"rule": "self.type == 'oidc' ? has(self.tokenUrl) && has(self.clientIdFilePath) && has(self.clientSecretFilePath) : !has(self.tokenUrl) && !has(self.clientIdFilePath) && !has(self.clientSecretFilePath) && !has(self.scope)", "message": "OIDC requires tokenUrl, clientIdFilePath and clientSecretFilePath"}
        ]
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct ApicurioConnectionSpec {
    pub timeout_ms: u64,
    pub max_retries: u32,
    pub retry_backoff_ms: u64,
    pub rate_limit_rps: u32,
}

impl Default for ApicurioConnectionSpec {
    fn default() -> Self {
        let defaults = ApicurioConnectionConfig::default();
        Self {
            timeout_ms: defaults.timeout_ms,
            max_retries: defaults.max_retries,
            retry_backoff_ms: defaults.retry_backoff_ms,
            rate_limit_rps: defaults.rate_limit_rps,
        }
    }
}

fn match_all() -> Vec<String> {
    vec!["*".into()]
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApicurioBackupOptionsSpec {
    #[serde(default = "match_all")]
    pub groups: Vec<String>,
    #[serde(default)]
    pub exclude_groups: Vec<String>,
    #[serde(default = "match_all")]
    pub artifacts: Vec<String>,
    #[serde(default)]
    pub exclude_artifacts: Vec<String>,
    #[serde(default = "default_true")]
    pub include_export: bool,
    #[serde(default)]
    pub include_versions: SchemaVersionSelection,
    #[serde(default = "default_true")]
    pub include_references: bool,
    #[serde(default)]
    pub fail_on_partial: bool,
    /// Positive snapshot cadence for `spec.continuous: true`, such as `15m` or `500ms`.
    /// Defaults to 15 minutes; one-shot backups snapshot once.
    #[serde(
        default,
        with = "super::duration",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<String>")]
    pub snapshot_interval: Option<Duration>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum RegistryProvider {
    Apicurio,
    Confluent,
}

impl From<RegistryProvider> for Provider {
    fn from(provider: RegistryProvider) -> Self {
        match provider {
            RegistryProvider::Apicurio => Self::Apicurio,
            RegistryProvider::Confluent => Self::Confluent,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum RegistryIdPolicy {
    #[default]
    Preserve,
    Rewrite,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RegistryCoordinate {
    pub source_group: String,
    pub source_name: String,
    pub target_group: String,
    pub target_name: String,
}

fn serializer_map_schema(_: &mut SchemaGenerator) -> Schema {
    let serializer = serde_json::json!({
        "type": "object",
        "required": ["type"],
        "properties": {
            "type": {"type": "string", "enum": ["raw", "confluent", "confluent_guid_header", "apicurio_compatible", "apicurio"]},
            "namespace": {"type": "string"},
            "id_kind": {"type": "string", "enum": ["numeric", "global", "content", "guid"]},
            "header": {"type": "string", "nullable": true},
            "width": {"type": "integer", "minimum": 0, "maximum": 255}
        }
    });
    let protobuf = serde_json::json!({
        "type": "string", "enum": ["indexes", "type_reference", "indexes_and_type_reference", "bare"]
    });
    let payload = serde_json::json!({
        "type": "object", "required": ["source", "target"],
        "properties": {
            "source": serializer,
            "target": serializer,
            "protobuf_source": protobuf,
            "protobuf_target": protobuf,
            "message": {"type": "string", "nullable": true},
            "protobuf_source_type_header": {"type": "string", "nullable": true},
            "protobuf_target_type_header": {"type": "string", "nullable": true}
        }
    });
    schemars::json_schema!({
        "type": "object",
        "additionalProperties": {
            "type": "object", "required": ["key", "value"],
            "properties": {"key": payload, "value": payload}
        }
    })
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct RegistryRestoreSpec {
    pub source: Option<RegistryProvider>,
    pub destination: Option<RegistryProvider>,
    pub id_policy: RegistryIdPolicy,
    pub coordinates: Vec<RegistryCoordinate>,
    #[schemars(schema_with = "serializer_map_schema")]
    pub serializers: BTreeMap<String, TopicProfile>,
    pub restore_global_settings: bool,
    pub dry_run: bool,
}

impl From<&RegistryRestoreSpec> for RestoreConfig {
    fn from(spec: &RegistryRestoreSpec) -> Self {
        Self {
            source: spec.source.map(Into::into),
            destination: spec.destination.map(Into::into),
            id_policy: match spec.id_policy {
                RegistryIdPolicy::Preserve => IdPolicy::Preserve,
                RegistryIdPolicy::Rewrite => IdPolicy::Rewrite,
            },
            coordinates: spec
                .coordinates
                .iter()
                .map(|coordinate| CoordinateMapping {
                    source_group: coordinate.source_group.clone(),
                    source_name: coordinate.source_name.clone(),
                    target_group: coordinate.target_group.clone(),
                    target_name: coordinate.target_name.clone(),
                })
                .collect(),
            serializers: spec.serializers.clone(),
            restore_global_settings: spec.restore_global_settings,
            dry_run: spec.dry_run,
        }
    }
}

async fn credential(path: &str, field: &str) -> Result<String> {
    read_credential_file(Path::new(path), &format!("Apicurio Registry auth.{field}")).await
}

async fn check_path(path: Option<&str>, field: &str) -> Result<()> {
    if let Some(path) = path {
        validate_credential_file(Path::new(path), &format!("Apicurio Registry {field}")).await?;
    }
    Ok(())
}

pub(crate) async fn resolve_apicurio(
    spec: Option<&ApicurioRegistrySpec>,
    backup: Option<&ApicurioBackupOptionsSpec>,
) -> Result<Option<ApicurioRegistryConfig>> {
    let Some(spec) = spec.filter(|spec| spec.enabled) else {
        return Ok(None);
    };
    let mut config = ApicurioRegistryConfig::new(&spec.url);
    config.api_version = match spec.api_version {
        ApicurioVersion::V2 => ApicurioApiVersion::V2,
        ApicurioVersion::V3 => ApicurioApiVersion::V3,
    };
    if let Some(tls) = &spec.tls {
        check_path(tls.ca_cert.as_deref(), "tls.ca_cert").await?;
        config.tls = Some(ApicurioRegistryTls {
            ca_cert: tls.ca_cert.clone(),
        });
    }
    config.connection = spec.connection.as_ref().map(|c| ApicurioConnectionConfig {
        timeout_ms: c.timeout_ms,
        max_retries: c.max_retries,
        retry_backoff_ms: c.retry_backoff_ms,
        rate_limit_rps: c.rate_limit_rps,
    });
    config.backup = backup.map(|b| ApicurioBackupOptions {
        groups: b.groups.clone(),
        exclude_groups: b.exclude_groups.clone(),
        artifacts: b.artifacts.clone(),
        exclude_artifacts: b.exclude_artifacts.clone(),
        include_export: b.include_export,
        include_versions: match b.include_versions {
            SchemaVersionSelection::All => VersionSelection::All,
            SchemaVersionSelection::Latest => VersionSelection::Latest,
        },
        include_references: b.include_references,
        fail_on_partial: b.fail_on_partial,
        snapshot_interval: b.snapshot_interval,
    });
    if config
        .backup_options()
        .snapshot_interval_or_default()
        .is_zero()
    {
        return Err(Error::config(
            "Apicurio Registry backupOptions.snapshotInterval must be greater than zero",
        ));
    }
    config.auth = match &spec.auth {
        None => None,
        Some(ApicurioAuthSpec::None) => Some(ApicurioRegistryAuth::None),
        Some(ApicurioAuthSpec::Basic {
            username_file_path,
            password_file_path,
        }) => Some(ApicurioRegistryAuth::Basic {
            username: credential(username_file_path, "usernameFilePath").await?,
            password: Secret::new(credential(password_file_path, "passwordFilePath").await?),
        }),
        Some(ApicurioAuthSpec::MutualTls {
            client_cert,
            client_key,
            ca_cert,
        }) => {
            check_path(Some(client_cert), "auth.client_cert").await?;
            check_path(Some(client_key), "auth.client_key").await?;
            check_path(ca_cert.as_deref(), "auth.ca_cert").await?;
            Some(ApicurioRegistryAuth::MutualTls {
                client_cert: Some(client_cert.clone()),
                client_key: Some(client_key.clone()),
                ca_cert: ca_cert.clone(),
            })
        }
        Some(ApicurioAuthSpec::Oidc {
            token_url,
            client_id_file_path,
            client_secret_file_path,
            scope,
        }) => Some(ApicurioRegistryAuth::Oidc {
            token_url: token_url.clone(),
            client_id: credential(client_id_file_path, "clientIdFilePath").await?,
            client_secret: Secret::new(
                credential(client_secret_file_path, "clientSecretFilePath").await?,
            ),
            scope: scope.clone(),
        }),
    };
    config
        .validate()
        .map_err(|e| Error::config(e.to_string()))?;
    Ok(Some(config))
}
