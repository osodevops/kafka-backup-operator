//! Schema Registry adapter for the Kafka Backup Operator.
//!
//! Handles resolution of schema registry specific configuration.

use std::{collections::HashMap, path::Path, time::Duration};

use kafka_backup_core::{
    oauth::{config::OauthConfig, Secret},
    schema_registry::{
        SchemaConnectionConfig, SchemaRegistryAuth, SchemaRegistryConfig, SchemaRegistryOAuth,
        SchemaRegistryTls as CoreSchemaRegistryTls,
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::oauth::{read_credential_file, validate_credential_file, OauthSpec};
use crate::{
    crd::default_true,
    error::{Error, Result},
};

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

/// TLS settings for a registry connection.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SchemaRegistryTls {
    /// Path to a PEM CA certificate that signs the registry's certificate.
    #[serde(default)]
    pub ca_cert: Option<String>,
}

/// Confluent Schema Registry request settings (wire names use snake_case).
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

/// Options for restoring schemas into `spec.schemaRegistry.url` before Kafka records.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SchemaRegistryRestoreOptions {
    /// `preserve_ids` (default) or `into_existing`.
    #[serde(default)]
    pub strategy: SchemaRestoreStrategy,

    /// `into_existing` only. When an original ID or version is held by a
    /// different schema, register the schema normally (new ID) and rewrite
    /// the schema IDs in the restored Confluent wire-format records
    /// in the selected topics. Off (strict): any such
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
    pub subject_mapping: HashMap<String, String>,

    /// Validate the whole restore without writing schemas or Kafka records.
    /// This does not plan against the live registry. `spec.dryRun` also enables it.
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
    /// conflict (strict: the restore fails before any change; `rewriteIds`:
    /// registered with a new ID). Never overwrites a version.
    IntoExisting,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum RegistryAuthSpec {
    None,
    Basic {
        #[serde(rename = "usernameFilePath")]
        username_file_path: String,
        #[serde(rename = "passwordFilePath")]
        password_file_path: String,
    },
    #[serde(rename = "mtls")]
    MutualTls {
        client_cert: String,
        client_key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ca_cert: Option<String>,
    },
    #[serde(rename = "oauth")]
    OAuth(SchemaRegistryOAuth),
}

pub(crate) fn registry_auth_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    let mounted_path = "^/.+";
    schemars::json_schema!({
        "type": "object",
        "required": ["type"],
        "properties": {
            "type": {"type": "string", "enum": ["none", "basic", "mtls", "oauth"]},
            "usernameFilePath": {"type": "string", "pattern": mounted_path, "description": "Mounted file containing the Basic username."},
            "passwordFilePath": {"type": "string", "pattern": mounted_path, "description": "Mounted file containing the Basic password."},
            "client_cert": {"type": "string", "pattern": mounted_path, "description": "Mounted PEM client certificate path."},
            "client_key": {"type": "string", "pattern": mounted_path, "description": "Mounted PEM client private key path."},
            "ca_cert": {"type": "string", "pattern": mounted_path, "description": "Optional mounted PEM CA certificate path."},
            "provider": {"type": "string"},
            "target_sr_cluster": {"type": "string"},
            "identity_pool_id": {"type": "string"}
        },
        "x-kubernetes-validations": [
            {
                "rule": "self.type == 'basic' ? has(self.usernameFilePath) && has(self.passwordFilePath) : !has(self.usernameFilePath) && !has(self.passwordFilePath)",
                "message": "usernameFilePath and passwordFilePath are required and only valid for Basic authentication"
            },
            {
                "rule": "self.type == 'mtls' ? has(self.client_cert) && has(self.client_key) : !has(self.client_cert) && !has(self.client_key) && !has(self.ca_cert)",
                "message": "client_cert and client_key are required for mTLS; these fields and ca_cert are only valid for mTLS"
            },
            {
                "rule": "self.type == 'oauth' ? has(self.provider) : !has(self.provider) && !has(self.target_sr_cluster) && !has(self.identity_pool_id)",
                "message": "provider is required for OAuth; OAuth binding fields are only valid for OAuth"
            }
        ]
    })
}

impl From<&SchemaRegistryTls> for CoreSchemaRegistryTls {
    fn from(tls: &SchemaRegistryTls) -> Self {
        Self {
            ca_cert: tls.ca_cert.clone(),
        }
    }
}

impl From<&SchemaRegistryConnectionConfig> for SchemaConnectionConfig {
    fn from(connection: &SchemaRegistryConnectionConfig) -> Self {
        Self {
            timeout_ms: connection.timeout_ms,
            max_retries: connection.max_retries,
            retry_backoff_ms: connection.retry_backoff_ms,
            rate_limit_rps: connection.rate_limit_rps,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedRegistryConfig {
    pub registry: SchemaRegistryConfig,
    pub oauth: Option<OauthConfig>,
}

pub(super) async fn resolve_registry(
    mut registry: SchemaRegistryConfig,
    auth: Option<&RegistryAuthSpec>,
    oauth: Option<&OauthSpec>,
) -> Result<ResolvedRegistryConfig> {
    if let Some(path) = registry.tls.as_ref().and_then(|tls| tls.ca_cert.as_deref()) {
        validate_credential_file(Path::new(path), "Schema Registry tls.ca_cert").await?;
    }

    let (auth, oauth) = match auth {
        None => (None, None),
        Some(RegistryAuthSpec::None) => (Some(SchemaRegistryAuth::None), None),
        Some(RegistryAuthSpec::Basic {
            username_file_path,
            password_file_path,
        }) => {
            let username = read_credential_file(
                Path::new(username_file_path),
                "Schema Registry Basic usernameFilePath",
            )
            .await?;
            let password = read_credential_file(
                Path::new(password_file_path),
                "Schema Registry Basic passwordFilePath",
            )
            .await?;
            (
                Some(SchemaRegistryAuth::Basic {
                    username,
                    password: Secret::new(password),
                }),
                None,
            )
        }
        Some(RegistryAuthSpec::MutualTls {
            client_cert,
            client_key,
            ca_cert,
        }) => {
            validate_credential_file(Path::new(client_cert), "Schema Registry auth.client_cert")
                .await?;
            validate_credential_file(Path::new(client_key), "Schema Registry auth.client_key")
                .await?;
            if let Some(path) = ca_cert {
                validate_credential_file(Path::new(path), "Schema Registry auth.ca_cert").await?;
            }
            (
                Some(SchemaRegistryAuth::MutualTls {
                    client_cert: client_cert.clone(),
                    client_key: client_key.clone(),
                    ca_cert: ca_cert.clone(),
                }),
                None,
            )
        }
        Some(RegistryAuthSpec::OAuth(binding)) => {
            let oauth = oauth.ok_or_else(|| {
                Error::config("Schema Registry OAuth requires spec.oauth.providers")
            })?;
            (
                Some(SchemaRegistryAuth::OAuth(binding.clone())),
                Some(oauth.resolve_provider(&binding.provider).await?),
            )
        }
    };
    registry.auth = auth;
    Ok(ResolvedRegistryConfig { registry, oauth })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn basic_reads_mounted_credentials_and_rejects_empty_or_missing_files() {
        let mount = tempfile::tempdir().unwrap();
        let root = mount.path().canonicalize().unwrap();
        let username = root.join("username");
        let password = root.join("password");
        let auth = serde_json::from_value(json!({
            "type": "basic",
            "usernameFilePath": username,
            "passwordFilePath": password
        }))
        .unwrap();
        let resolve = || {
            resolve_registry(
                SchemaRegistryConfig::new("https://registry.example"),
                Some(&auth),
                None,
            )
        };
        tokio::fs::write(&username, "test-user\r\n").await.unwrap();
        assert!(resolve()
            .await
            .unwrap_err()
            .to_string()
            .contains("Cannot access Schema Registry Basic passwordFilePath"));
        tokio::fs::write(&password, " \n").await.unwrap();
        assert!(resolve()
            .await
            .unwrap_err()
            .to_string()
            .contains("passwordFilePath is empty"));
        tokio::fs::write(&password, "test-password\n")
            .await
            .unwrap();
        let resolved = resolve().await.unwrap();
        assert!(
            matches!(resolved.registry.auth, Some(SchemaRegistryAuth::Basic { username, password })
            if username == "test-user" && password.expose() == "test-password")
        );
        assert!(resolved.oauth.is_none());
    }

    #[tokio::test]
    async fn mtls_rejects_relative_credential_paths() {
        let auth = serde_json::from_value(json!({
            "type": "mtls",
            "client_cert": "relative/client.crt",
            "client_key": "/outside/client.key"
        }))
        .unwrap();
        let error = resolve_registry(
            SchemaRegistryConfig::new("https://registry.example"),
            Some(&auth),
            None,
        )
        .await
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("Schema Registry auth.client_cert must be an absolute file path"));
    }

    #[tokio::test]
    async fn mtls_passes_validated_paths_to_core() {
        let mount = tempfile::tempdir().unwrap();
        let root = mount.path().canonicalize().unwrap();
        let cert = root.join("client.crt");
        let key = root.join("client.key");
        let ca = root.join("ca.crt");
        for path in [&cert, &key, &ca] {
            tokio::fs::write(path, "").await.unwrap();
        }
        let auth = serde_json::from_value(json!({
            "type": "mtls",
            "client_cert": cert,
            "client_key": key,
            "ca_cert": ca
        }))
        .unwrap();
        let mut registry = SchemaRegistryConfig::new("https://registry.example");
        registry.tls = Some(serde_json::from_value(json!({"ca_cert": ca})).unwrap());
        let resolved = resolve_registry(registry, Some(&auth), None).await.unwrap();
        assert_eq!(
            resolved
                .registry
                .tls
                .unwrap()
                .ca_cert
                .as_deref()
                .map(Path::new),
            Some(ca.as_path())
        );
        assert!(
            matches!(resolved.registry.auth, Some(SchemaRegistryAuth::MutualTls {
            client_cert, client_key, ca_cert: Some(ca_cert),
        }) if Path::new(&client_cert) == cert && Path::new(&client_key) == key && Path::new(&ca_cert) == ca)
        );
    }
}
