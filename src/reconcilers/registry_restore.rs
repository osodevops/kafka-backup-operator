use std::{path::PathBuf, sync::Arc};

use kafka_backup_core::{
    registry_restore::{
        engine::{RegistryPlan, RegistryRestore, Target},
        snapshot, IdPolicy, Provider,
    },
    restore::transform::RecordTransformHandle,
    schema_registry::run as confluent,
    storage::create_backend,
    Config, RestoreEngine,
};
use tokio_util::sync::CancellationToken;
use tracing::info;

use crate::{Error, Result};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config(overrides: serde_json::Value) -> Config {
        let mut value = json!({
            "mode": "restore",
            "backup_id": "test-registry",
            "storage": {"backend": "memory"}
        });
        value
            .as_object_mut()
            .unwrap()
            .extend(overrides.as_object().unwrap().clone());
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn selects_upstream_routes_and_requires_unambiguous_transforms() {
        use Provider::{Apicurio, Confluent};
        for (overrides, legacy, neutral) in [
            (json!({"schema_registry": {"url": "http://sr"}}), true, None),
            (
                json!({"apicurio_registry": {"url": "http://ap"}}),
                false,
                Some((Apicurio, Apicurio)),
            ),
            (
                json!({"schema_registry": {"url": "http://sr"}, "apicurio_registry": {"url": "http://ap"}}),
                true,
                Some((Apicurio, Apicurio)),
            ),
            (
                json!({"schema_registry": {"url": "http://sr"}, "apicurio_registry": {"url": "http://ap"}, "registry_restore": {"source": "confluent", "destination": "apicurio", "id_policy": "rewrite"}}),
                false,
                Some((Confluent, Apicurio)),
            ),
            (
                json!({"schema_registry": {"url": "http://sr"}, "registry_restore": {"source": "apicurio", "destination": "confluent", "id_policy": "rewrite"}}),
                false,
                Some((Apicurio, Confluent)),
            ),
        ] {
            assert_eq!(
                route(&config(overrides)).unwrap(),
                Route {
                    confluent: legacy,
                    neutral
                }
            );
        }
        for (overrides, expected) in [
            (
                json!({"apicurio_registry": {"url": "http://ap", "enabled": false}, "registry_restore": {"destination": "apicurio"}}),
                "enabled target",
            ),
            (
                json!({"apicurio_registry": {"url": "http://ap"}, "registry_restore": {"source": "confluent"}}),
                "idPolicy",
            ),
            (
                json!({"apicurio_registry": {"url": "http://ap"}, "schema_registry": {"url": "http://sr"}, "registry_restore": {"source": "confluent"}}),
                "explicit destination",
            ),
            (
                json!({"apicurio_registry": {"url": "http://ap"}, "schema_registry": {"url": "http://sr", "restore": {"strategy": "into_existing", "rewrite_ids": true}}}),
                "dual registry restore",
            ),
        ] {
            let error = route(&config(overrides)).unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[tokio::test]
    async fn restore_failure_does_not_install_a_record_transform() {
        let mut config = config(json!({
            "target": {"bootstrap_servers": ["broker:9092"]},
            "restore": {},
            "apicurio_registry": {"url": "http://127.0.0.1:1"}
        }));
        let error = super::super::restore::restore_registry_before_records(&mut config)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("before Kafka replay"), "{error}");
        assert!(config.restore.unwrap().record_transform.is_none());
    }

    #[tokio::test]
    async fn verified_registry_restore_installs_transform_for_kafka_replay() {
        use http_body_util::Full;
        use hyper::{body::Bytes, server::conn::http1, service::service_fn, Response};
        use hyper_util::rt::TokioIo;
        use kafka_backup_core::{
            manifest::{BackupManifest, BackupRecord},
            schema_registry::snapshot::SnapshotInfo,
        };
        use std::convert::Infallible;
        use tokio::net::TcpListener;

        crate::install_crypto_provider();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let mock = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(http1::Builder::new().serve_connection(
                    TokioIo::new(socket),
                    service_fn(|request| async move {
                        let (status, body) = match request.uri().path() {
                            "/apis/registry/v3/system/info" => (200, r#"{"version":"3.1.0"}"#),
                            _ => (404, "{}"),
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(status)
                                .body(Full::new(Bytes::from_static(body.as_bytes())))
                                .unwrap(),
                        )
                    }),
                ));
            }
        });
        let mut config = config(json!({
            "target": {"bootstrap_servers": ["broker:9092"]},
            "restore": {},
            "apicurio_registry": {"url": url, "connection": {"max_retries": 0}},
            "registry_restore": {"id_policy": "rewrite", "serializers": {"orders": {
                "key": {"source": {"type": "raw"}, "target": {"type": "raw"}},
                "value": {"source": {"type": "raw"}, "target": {"type": "raw"}}
            }}}
        }));
        let storage = create_backend(&config.storage).unwrap();
        let manifest = BackupManifest::new(config.backup_id.clone());
        storage
            .put(
                &format!("{}/manifest.json", config.backup_id),
                serde_json::to_vec(&manifest).unwrap().into(),
            )
            .await
            .unwrap();
        let checkpoint = tempfile::tempdir().unwrap();
        let apicurio = config.apicurio_registry.as_ref().unwrap();
        let engine = RegistryRestore::new(
            snapshot::Snapshot {
                provider: Provider::Apicurio,
                source_url: "http://source".into(),
                api_version: "v3".into(),
                schemas: Vec::new(),
                settings: Vec::new(),
                global: json!({}),
                groups: Default::default(),
                artifacts: Default::default(),
                info: Some(SnapshotInfo {
                    format_version: 2,
                    complete: true,
                    ..Default::default()
                }),
                digest: "empty-test-snapshot".into(),
                prefix: "test-registry/apicurio-registry".into(),
            },
            config.registry_restore.clone().unwrap(),
            Target::apicurio(apicurio).unwrap(),
            storage,
            apicurio.url.clone(),
            Some(&checkpoint.path().join("restore")),
        )
        .unwrap();
        let plan = engine.plan().await.unwrap();
        execute(&mut config, Prepared { engine, plan })
            .await
            .unwrap();

        let transform = config.restore.unwrap().record_transform.unwrap();
        let mut record = BackupRecord {
            key: None,
            value: Some(vec![0, 0, 0, 0, 1]),
            headers: Vec::new(),
            timestamp: 0,
            offset: 7,
        };
        transform.transform("orders", &mut record).unwrap();
        assert_eq!(record.offset, 7);
        assert_eq!(record.value.as_deref(), Some(&[0, 0, 0, 0, 1][..]));
        assert!(transform.transform("unconfigured", &mut record).is_err());
        mock.abort();
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Route {
    pub confluent: bool,
    pub neutral: Option<(Provider, Provider)>,
}

pub(super) fn route(config: &Config) -> Result<Route> {
    let confluent = confluent::enabled(config);
    let apicurio = config
        .apicurio_registry
        .as_ref()
        .is_some_and(|ap| ap.enabled);
    let options = config.registry_restore.as_ref();
    let source = options.and_then(|o| o.source);
    let destination = options.and_then(|o| o.destination);
    let rewrite = options.is_some_and(|o| o.id_policy == IdPolicy::Rewrite);
    let (legacy, neutral) = match destination {
        Some(Provider::Apicurio) if apicurio => (false, Some(Provider::Apicurio)),
        Some(Provider::Confluent) if confluent.is_some() => {
            if source != Some(Provider::Apicurio) {
                return Err(Error::config(
                    "Use schemaRegistry.restoreOptions for Confluent-to-Confluent restore",
                ));
            }
            if confluent.is_some_and(|sr| sr.restore.is_some()) {
                return Err(Error::config("schemaRegistry.restoreOptions does not apply to a cross-provider restore; use registryRestore"));
            }
            (false, Some(Provider::Confluent))
        }
        Some(_) => {
            return Err(Error::config(
                "registryRestore.destination requires an enabled target registry",
            ))
        }
        None => {
            if options.is_some() && !apicurio {
                return Err(Error::config("registryRestore requires an enabled Apicurio target or an explicit cross-provider destination"));
            }
            if source.is_some() && apicurio && confluent.is_some() {
                return Err(Error::config("registryRestore.source requires an explicit destination when both targets are enabled"));
            }
            if apicurio
                && confluent
                    .and_then(|sr| sr.restore.as_ref())
                    .is_some_and(|r| r.rewrite_ids)
            {
                return Err(Error::config("Implicit dual registry restore cannot combine Confluent ID rewriting with an Apicurio record transform; select an explicit destination"));
            }
            (confluent.is_some(), apicurio.then_some(Provider::Apicurio))
        }
    };
    let neutral = neutral.map(|destination| (source.unwrap_or(destination), destination));
    if neutral.is_some_and(|(source, destination)| source != destination) && !rewrite {
        return Err(Error::config(
            "Cross-provider registry restore requires registryRestore.idPolicy: rewrite",
        ));
    }
    Ok(Route {
        confluent: legacy,
        neutral,
    })
}

pub(super) struct Prepared {
    engine: RegistryRestore,
    plan: RegistryPlan,
}

fn restore_error(error: impl std::fmt::Display) -> Error {
    Error::core(format!(
        "Registry restore failed before Kafka replay: {error}"
    ))
}

pub(super) async fn preflight_kafka(config: &Config) -> Result<()> {
    config
        .validate()
        .map_err(|error| restore_error(format!("Kafka preflight failed: {error}")))?;
    let mut preflight = config.clone();
    let options = preflight.restore.get_or_insert_with(Default::default);
    options.dry_run = true;
    // Always decode the archive before registry writes, but preserve an explicit
    // opt-out from tracking-header/consumer-snapshot requirements.
    if options.header_preflight == kafka_backup_core::config::HeaderPreflightMode::Skip {
        options.reset_consumer_offsets = false;
        options.auto_consumer_groups = false;
    }
    options.header_preflight = kafka_backup_core::config::HeaderPreflightMode::Full;
    let report = RestoreEngine::new(preflight)
        .map_err(|error| restore_error(format!("Kafka preflight failed: {error}")))?
        .dry_run()
        .await
        .map_err(|error| restore_error(format!("Kafka preflight failed: {error}")))?;
    for warning in &report.warnings {
        tracing::warn!(backup_id = %config.backup_id, %warning, "Kafka preflight warning");
    }
    let mut errors = report.errors;
    if let Some(headers) = report.header_preflight {
        for error in headers.errors {
            if !errors.contains(&error) {
                errors.push(error);
            }
        }
    }
    if !report.valid || !errors.is_empty() {
        return Err(restore_error(format!(
            "Kafka preflight failed: {}",
            errors.join("; ")
        )));
    }
    Ok(())
}

pub(super) async fn prepare(config: &Config, route: &Route) -> Result<Option<Prepared>> {
    let Some((source, destination)) = route.neutral else {
        return Ok(None);
    };
    let options = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::config("Kafka restore options are required"))?;
    if options.rewrite_schema_ids {
        return Err(Error::config(
            "Confluent schema ID rewriting cannot be combined with registryRestore",
        ));
    }
    let topics = &config
        .target
        .as_ref()
        .ok_or_else(|| Error::config("Kafka restore target is required"))?
        .topics;
    let storage = create_backend(&config.storage).map_err(restore_error)?;
    let snapshot = snapshot::load(storage.as_ref(), &config.backup_id, source)
        .await
        .map_err(restore_error)?;
    let (target, url) = match destination {
        Provider::Apicurio => {
            let ap = config
                .apicurio_registry
                .as_ref()
                .ok_or_else(|| Error::config("Apicurio target is required"))?;
            (Target::apicurio(ap).map_err(restore_error)?, &ap.url)
        }
        Provider::Confluent => {
            let sr = confluent::enabled(config)
                .ok_or_else(|| Error::config("Confluent target is required"))?;
            (Target::confluent(sr).map_err(restore_error)?, &sr.url)
        }
    };
    let uri: hyper::Uri = url
        .parse()
        .map_err(|_| Error::config("Invalid registry target URL"))?;
    let scheme = uri
        .scheme_str()
        .ok_or_else(|| Error::config("Registry target URL requires a scheme"))?;
    let authority = uri
        .authority()
        .ok_or_else(|| Error::config("Registry target URL requires an authority"))?;
    let host = authority
        .as_str()
        .rsplit('@')
        .next()
        .unwrap_or(authority.as_str());
    let identity = target
        .identity(&format!("{scheme}://{host}{}", uri.path()))
        .await
        .map_err(restore_error)?;
    let checkpoint = PathBuf::from("/tmp/kafka-backup-operator/registry-restore").join(
        snapshot::hash(format!("{}:{}:{identity}", config.backup_id, snapshot.digest).as_bytes())
            .replace(':', "-"),
    );
    let engine = RegistryRestore::new(
        snapshot,
        config.registry_restore.clone().unwrap_or_default(),
        target,
        storage,
        identity,
        Some(&checkpoint),
    )
    .map_err(restore_error)?;
    let plan = engine.plan().await.map_err(restore_error)?;
    if !plan.conflicts.is_empty() {
        return Err(restore_error(plan.conflicts.join("; ")));
    }
    engine
        .preflight_records(&config.backup_id, options, topics)
        .await
        .map_err(restore_error)?;
    Ok(Some(Prepared { engine, plan }))
}

pub(super) async fn execute(config: &mut Config, prepared: Prepared) -> Result<()> {
    let Prepared { engine, plan } = prepared;
    let cancel = CancellationToken::new();
    let execute = engine.execute_with_cancel(&plan, cancel.clone());
    tokio::pin!(execute);
    let (mut report, transform) = if let Some(shutdown) = crate::shutdown::current() {
        tokio::select! {
            biased;
            _ = shutdown => {
                cancel.cancel();
                execute.await.map_err(restore_error)?;
                return Err(restore_error("interrupted"));
            }
            outcome = &mut execute => outcome,
        }
    } else {
        execute.await
    }
    .map_err(restore_error)?;
    engine.verify(&report).await.map_err(restore_error)?;
    let options = config
        .restore
        .as_mut()
        .ok_or_else(|| Error::config("Kafka restore options are required"))?;
    let topics = &config
        .target
        .as_ref()
        .ok_or_else(|| Error::config("Kafka restore target is required"))?
        .topics;
    if let Err(error) = engine
        .preflight_records_with_transform(&config.backup_id, options, topics, &transform)
        .await
    {
        report
            .failures
            .push(format!("Destination record preflight failed: {error:#}"));
        engine.write_report(&report).await.map_err(|write| {
            restore_error(format!(
                "{error:#}; could not write registry report: {write:#}"
            ))
        })?;
        return Err(restore_error(error));
    }
    options.record_transform = Some(RecordTransformHandle::new(Arc::new(transform)));
    info!(backup_id = %config.backup_id, "Provider-neutral registry restore completed");
    Ok(())
}
