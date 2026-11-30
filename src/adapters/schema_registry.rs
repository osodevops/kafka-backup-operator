//! Schema Registry adapter for the Kafka Backup Operator.
//!
//! Handles resolution of schema registry specific configuration.

use std::path::Path;

use kafka_backup_core::{
    oauth::{config::OauthConfig, Secret},
    schema_registry::{
        SchemaConnectionConfig, SchemaRegistryAuth, SchemaRegistryConfig, SchemaRegistryOAuth,
        SchemaRegistryTls as CoreSchemaRegistryTls,
    },
};
use serde::{Deserialize, Serialize};

use super::oauth::{read_credential_file, validate_credential_file, OauthSpec};
use crate::crd::{SchemaRegistryConnectionConfig, SchemaRegistryTls};
use crate::error::{Error, Result};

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
