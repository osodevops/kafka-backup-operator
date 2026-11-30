//! OAuth adapter config specifications for the Kafka backup operator.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use crate::adapters::convert_struct_to_crd_json_schema;
use crate::{Error, Result};
use kafka_backup_core::oauth::{
    config::normalise_pool_list, framing::validate_extension, http::ClientAuth,
    AzureManagedIdentityConfig as CoreAzureManagedIdentityConfig,
    AzureWorkloadIdentityConfig as CoreAzureWorkloadIdentityConfig, CacheConfig, ClusterBinding,
    FileProviderConfig as CoreFileProviderConfig, OauthConfig,
    OidcProviderConfig as CoreOidcProviderConfig, ProviderConfig, SaslExtensions, Secret,
    StaticProviderConfig as CoreStaticProviderConfig,
};
use schemars::{JsonSchema, Schema};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OauthSpec {
    /// Named token providers selected by Kafka cluster or Schema Registry authentication.
    #[serde(default)]
    pub providers: BTreeMap<String, OidcProviderConfig>,
    /// Token cache timing settings. Uses humantime durations (`30s`, `5m`, etc.).
    #[serde(default, skip_serializing_if = "cache_is_default")]
    #[schemars(schema_with = "convert_struct_to_crd_json_schema")]
    pub cache: CacheConfig,
}

/// `source.security.oauth` / `target.security.oauth`: which provider a
/// cluster authenticates with, and the SASL extensions sent with its tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OauthClusterBinding {
    /// A key of `oauth.providers`.
    pub provider: String,
    /// RFC 7628 SASL extensions sent with the token.
    #[serde(default)]
    pub extensions: OauthSaslExtensions,
}

impl From<&OauthClusterBinding> for ClusterBinding {
    fn from(binding: &OauthClusterBinding) -> Self {
        Self {
            provider: binding.provider.clone(),
            extensions: SaslExtensions {
                logical_cluster: binding.extensions.logical_cluster.clone(),
                identity_pool_id: binding.extensions.identity_pool_id.clone(),
            },
        }
    }
}

/// The SASL extensions Confluent Cloud understands. Both are optional.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OauthSaslExtensions {
    /// The Kafka cluster ID (`lkc-...`).
    #[serde(
        rename = "logicalCluster",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub logical_cluster: Option<String>,
    /// The identity pool ID (`pool-...`), or a comma-separated list.
    #[serde(
        rename = "identityPoolId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub identity_pool_id: Option<String>,
}

impl OauthSaslExtensions {
    /// The extensions as sent: empty values dropped, a pool list normalised
    /// to `pool-a,pool-b`, every value checked against RFC 7628.
    pub fn to_map(&self) -> std::result::Result<BTreeMap<String, String>, String> {
        let mut map = BTreeMap::new();
        if let Some(cluster) = self.logical_cluster.as_deref().map(str::trim) {
            if !cluster.is_empty() {
                map.insert("logicalCluster".to_string(), cluster.to_string());
            }
        }
        if let Some(pools) = &self.identity_pool_id {
            let list = normalise_pool_list(pools);
            if !list.is_empty() {
                map.insert("identityPoolId".to_string(), list);
            }
        }
        for (k, v) in &map {
            validate_extension(k, v)?;
        }
        Ok(map)
    }
}

pub(crate) fn broker_oauth_schema(_: &mut schemars::SchemaGenerator) -> Schema {
    schemars::json_schema!({
        "type": "object",
        "required": ["provider"],
        "properties": {
            "provider": {"type": "string", "minLength": 1},
            "extensions": {
                "type": "object",
                "properties": {
                    "logicalCluster": {"type": "string"},
                    "identityPoolId": {"type": "string"}
                }
            }
        }
    })
}

impl OauthSpec {
    pub(super) async fn resolve_provider(&self, name: &str) -> Result<OauthConfig> {
        let provider_spec = self.providers.get(name).ok_or_else(|| {
            Error::config(format!(
                "OAuth provider '{name}' is not defined in spec.oauth.providers"
            ))
        })?;
        let provider = match provider_spec {
            OidcProviderConfig::OidcClientCredentials(spec) => {
                let client_id =
                    read_credential_file(&spec.client_id_file_path, "OAuth clientIdFilePath")
                        .await?;
                let client_secret = Secret::new(
                    read_credential_file(
                        &spec.client_secret_file_path,
                        "OAuth clientSecretFilePath",
                    )
                    .await?,
                );
                if let Some(path) = spec.ca_cert.as_deref() {
                    validate_credential_file(path, "OAuth caCert").await?;
                }
                ProviderConfig::OidcClientCredentials(CoreOidcProviderConfig {
                    token_endpoint_url: spec.token_endpoint_url.clone(),
                    issuer: spec.issuer.clone(),
                    client_id,
                    client_secret,
                    client_auth: spec.client_auth,
                    scope: spec.scope.clone(),
                    audience: spec.audience.clone(),
                    extra_params: spec.extra_params.clone(),
                    ca_cert: spec.ca_cert.clone(),
                    allow_insecure_http: spec.allow_insecure_http,
                })
            }
            OidcProviderConfig::AzureManagedIdentity(spec) => {
                ProviderConfig::AzureManagedIdentity(CoreAzureManagedIdentityConfig {
                    resource: spec.resource.clone(),
                    scope: spec.scope.clone(),
                    client_id: spec.client_id.clone(),
                    endpoint: spec.endpoint.clone(),
                })
            }
            OidcProviderConfig::AzureWorkloadIdentity(spec) => {
                if let Some(path) = spec.token_file.as_deref() {
                    validate_credential_file(path, "OAuth tokenFile").await?;
                }
                ProviderConfig::AzureWorkloadIdentity(CoreAzureWorkloadIdentityConfig {
                    scope: spec.scope.clone(),
                    tenant_id: spec.tenant_id.clone(),
                    client_id: spec.client_id.clone(),
                    token_file: spec.token_file.clone(),
                    authority_host: spec.authority_host.clone(),
                })
            }
            OidcProviderConfig::File(spec) => {
                validate_credential_file(&spec.path, "OAuth file path").await?;
                if let Some(path) = spec.expires_at_file.as_deref() {
                    validate_credential_file(path, "OAuth expiresAtFile").await?;
                }
                ProviderConfig::File(CoreFileProviderConfig {
                    path: spec.path.clone(),
                    expires_at_file: spec.expires_at_file.clone(),
                })
            }
            OidcProviderConfig::Static(spec) => ProviderConfig::Static(CoreStaticProviderConfig {
                token: spec.token.clone(),
            }),
        };
        Ok(OauthConfig {
            providers: [(name.to_owned(), provider)].into(),
            cache: self.cache.clone(),
        })
    }
}

fn cache_is_default(cache: &CacheConfig) -> bool {
    cache.refresh_fraction.is_none()
        && cache.refresh_before_expiry.is_none()
        && cache.clock_skew.is_none()
        && cache.min_refresh_interval.is_none()
}

fn client_auth_schema(_: &mut schemars::SchemaGenerator) -> Schema {
    schemars::json_schema!({"type": "string", "enum": ["basic", "post"]})
}

/// `oauth.providers.<name>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum OidcProviderConfig {
    /// RFC 6749 client credentials (Entra ID, Okta, Keycloak, ...).
    OidcClientCredentials(OidcClientProviderConfig),
    /// Azure managed identity through IMDS (VMs, VMSS, AKS pod identity).
    AzureManagedIdentity(AzureManagedIdentityConfig),
    /// Azure workload identity: federated token exchange (AKS).
    AzureWorkloadIdentity(AzureWorkloadIdentityConfig),
    /// A token file kept fresh by something else.
    File(FileProviderConfig),
    /// A fixed token. Tests only.
    Static(StaticProviderConfig),
}

impl JsonSchema for OidcProviderConfig {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "OidcProviderConfig".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> Schema {
        // Declare shared properties once: kube cannot merge the derived enum's
        // differing scope/clientId schemas into a structural CRD.
        schemars::json_schema!({
            "type": "object",
            "required": ["type"],
            "properties": {
                "type": {"type": "string", "enum": ["oidc_client_credentials", "azure_managed_identity", "azure_workload_identity", "file", "static"]},
                "tokenEndpointUrl": {"type": "string", "nullable": true},
                "issuer": {"type": "string", "nullable": true},
                "clientIdFilePath": {"type": "string", "pattern": "^/.+"},
                "clientSecretFilePath": {"type": "string", "pattern": "^/.+"},
                "clientAuth": {"type": "string", "enum": ["basic", "post"]},
                "scope": {"type": "string", "nullable": true},
                "audience": {"type": "string", "nullable": true},
                "extraParams": {"type": "object", "additionalProperties": {"type": "string"}},
                "caCert": {"type": "string", "pattern": "^/.+", "nullable": true},
                "allowInsecureHttp": {"type": "boolean"},
                "resource": {"type": "string", "nullable": true},
                "clientId": {"type": "string", "nullable": true},
                "endpoint": {"type": "string", "nullable": true},
                "tenantId": {"type": "string", "nullable": true},
                "tokenFile": {"type": "string", "pattern": "^/.+", "nullable": true},
                "authorityHost": {"type": "string", "nullable": true},
                "path": {"type": "string", "pattern": "^/.+"},
                "expiresAtFile": {"type": "string", "pattern": "^/.+", "nullable": true},
                "token": {"type": "string"}
            },
            "x-kubernetes-validations": [
                {"rule": "self.type == 'oidc_client_credentials' ? has(self.clientIdFilePath) && has(self.clientSecretFilePath) && (has(self.tokenEndpointUrl) != has(self.issuer)) : !has(self.tokenEndpointUrl) && !has(self.issuer) && !has(self.clientIdFilePath) && !has(self.clientSecretFilePath) && !has(self.clientAuth) && !has(self.audience) && !has(self.extraParams) && !has(self.caCert) && !has(self.allowInsecureHttp)", "message": "OIDC requires clientIdFilePath, clientSecretFilePath and exactly one of tokenEndpointUrl or issuer; OIDC-only fields require type oidc_client_credentials"},
                {"rule": "self.type == 'azure_managed_identity' ? has(self.resource) || has(self.scope) : !has(self.resource) && !has(self.endpoint)", "message": "Managed identity requires resource or scope; resource and endpoint require type azure_managed_identity"},
                {"rule": "self.type == 'azure_workload_identity' ? has(self.scope) : !has(self.tenantId) && !has(self.tokenFile) && !has(self.authorityHost)", "message": "Workload identity requires scope; tenantId, tokenFile and authorityHost require type azure_workload_identity"},
                {"rule": "self.type == 'file' ? has(self.path) : !has(self.path) && !has(self.expiresAtFile)", "message": "File providers require path; path and expiresAtFile require type file"},
                {"rule": "self.type == 'static' ? has(self.token) : !has(self.token)", "message": "Static providers require token; token requires type static"},
                {"rule": "self.type in ['azure_managed_identity', 'azure_workload_identity'] || !has(self.clientId)", "message": "clientId is an Azure identity ID, not an OIDC credential file"},
                {"rule": "self.type in ['oidc_client_credentials', 'azure_managed_identity', 'azure_workload_identity'] || !has(self.scope)", "message": "scope requires an OIDC or Azure provider"}
            ]
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OidcClientProviderConfig {
    /// The token endpoint. Set exactly one of `tokenEndpointUrl` and `issuer`.
    #[serde(default)]
    pub token_endpoint_url: Option<String>,
    /// OIDC issuer; the token endpoint is discovered from `{issuer}/.well-known/openid-configuration`.
    #[serde(default)]
    pub issuer: Option<String>,
    /// Path to the file containing the client ID.
    pub client_id_file_path: PathBuf,
    /// Path to the file containing the client secret.
    pub client_secret_file_path: PathBuf,
    /// `basic` (default) or `post` client authentication.
    #[serde(default)]
    #[schemars(schema_with = "client_auth_schema")]
    pub client_auth: ClientAuth,
    /// OAuth scope to request. Optional.
    #[serde(default)]
    pub scope: Option<String>,
    /// Sent as the `audience` parameter (Okta, Auth0). Entra uses `scope`.
    #[serde(default)]
    pub audience: Option<String>,
    /// Extra form parameters for the token request.
    #[serde(default)]
    pub extra_params: BTreeMap<String, String>,
    /// Extra CA certificate (PEM) for a private identity provider.
    #[serde(default)]
    pub ca_cert: Option<PathBuf>,
    /// Allow `http://` to a non-loopback host. Client secrets then travel in
    /// clear text; for isolated test networks only.
    #[serde(default)]
    pub allow_insecure_http: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AzureManagedIdentityConfig {
    /// The resource (`api://<app id>`). Or give `scope`.
    #[serde(default)]
    pub resource: Option<String>,
    /// An Entra scope (`api://<app id>/.default`); `/.default` is dropped to
    /// form the resource.
    #[serde(default)]
    pub scope: Option<String>,
    /// Client ID of a user-assigned managed identity. Unset: the
    /// system-assigned identity.
    #[serde(default)]
    pub client_id: Option<String>,
    /// Override the IMDS token endpoint (tests, proxies).
    #[serde(default)]
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AzureWorkloadIdentityConfig {
    /// The Entra scope (`api://<app id>/.default`).
    pub scope: String,
    /// Default `AZURE_TENANT_ID`.
    #[serde(default)]
    pub tenant_id: Option<String>,
    /// Default `AZURE_CLIENT_ID`.
    #[serde(default)]
    pub client_id: Option<String>,
    /// Default `AZURE_FEDERATED_TOKEN_FILE`.
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    /// Default `AZURE_AUTHORITY_HOST`, else `https://login.microsoftonline.com/`.
    #[serde(default)]
    pub authority_host: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct FileProviderConfig {
    /// Read on every refresh; surrounding whitespace is trimmed.
    pub path: PathBuf,
    /// Optional file holding the expiry (RFC 3339 or Unix seconds). Unset:
    /// the JWT `exp` claim, if any.
    #[serde(default)]
    pub expires_at_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StaticProviderConfig {
    #[schemars(with = "String")]
    pub token: Secret,
}

pub(super) async fn read_credential_file(path: &Path, field: &str) -> Result<String> {
    validate_credential_file(path, field).await?;
    let mut value = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| Error::config(format!("Cannot read {field}: {e}")))?;
    value.truncate(value.trim_end_matches(['\r', '\n']).len());
    if value.trim().is_empty() {
        return Err(Error::config(format!("{field} is empty")));
    }
    Ok(value)
}

pub(super) async fn validate_credential_file(path: &Path, field: &str) -> Result<()> {
    if !path.is_absolute() {
        return Err(Error::config(format!(
            "{field} must be an absolute file path"
        )));
    }
    let metadata = tokio::fs::metadata(path)
        .await
        .map_err(|e| Error::config(format!("Cannot access {field}: {e}")))?;
    if !metadata.is_file() {
        return Err(Error::config(format!(
            "{field} must point to a regular file"
        )));
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    #[cfg(unix)]
    #[tokio::test]
    async fn configured_absolute_paths_can_follow_projected_secret_symlinks() {
        let mount = tempfile::tempdir().unwrap();
        let root = mount.path().join("credentials");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(mount.path().join("current"), "test\n").unwrap();
        let projected = root.join("projected");
        std::os::unix::fs::symlink("../current", &projected).unwrap();
        assert_eq!(
            read_credential_file(&projected, "credential")
                .await
                .unwrap(),
            "test"
        );
        assert!(validate_credential_file(&root, "credential").await.is_err());
    }
}
