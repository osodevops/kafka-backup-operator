//! Adapters for converting CRD specs to kafka-backup-core configuration types

pub(crate) mod apicurio_registry;
mod backup_config;
mod core_integration;
pub(crate) mod duration;
mod evidence;
mod oauth;
mod restore_config;
mod schema_registry;
mod secrets;
mod storage_config;
mod tls_files;
mod validation_config;

pub use apicurio_registry::{ApicurioBackupSpec, ApicurioRegistrySpec, RegistryRestoreSpec};
pub use backup_config::*;
pub use core_integration::*;
pub use evidence::*;
pub use oauth::*;
pub use restore_config::*;
pub use schema_registry::{
    RegistryAuthSpec, ResolvedRegistryConfig, SchemaRegistryBackupConfig,
    SchemaRegistryRestoreConfig, SchemaRegistryTls, SchemaRestoreStrategy, SchemaVersionSelection,
};
pub use secrets::*;
pub use storage_config::*;
pub use tls_files::*;
pub use validation_config::*;

pub(crate) fn convert_struct_to_crd_json_schema(
    _: &mut schemars::SchemaGenerator,
) -> schemars::Schema {
    schemars::json_schema!({"type": "object"})
}
