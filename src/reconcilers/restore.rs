//! KafkaRestore reconciler
//!
//! Handles the business logic for restore operations including:
//! - Spec validation
//! - Backup reference resolution
//! - Restore execution with PITR support
//! - Offset recovery
//! - Rollback handling

use std::time::{Duration, Instant};

use chrono::Utc;
use kafka_backup_core::restore::engine::RestoreEngine;
use kafka_backup_core::restore::ThreePhaseRestore;
use kafka_backup_core::{config::Config, schema_registry::run as registry};
use kube::{
    api::{Patch, PatchParams},
    runtime::controller::Action,
    Api, Client, ResourceExt,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::status;
use crate::adapters::{
    build_restore_config, default_tls_dir, resolve_restore_registry, restore_is_dry_run,
    to_core_restore_config, ResolvedBackupSource, ResolvedStorage, TlsFileManager,
};
use crate::crd::{KafkaBackup, KafkaRestore};
use crate::error::{Error, Result};
use crate::metrics;
use crate::reconcilers::runs::{self, RunningState};

const KIND: &str = "KafkaRestore";

pub(super) async fn restore_registry_before_records(config: &mut Config) -> Result<()> {
    let route = super::registry_restore::route(config)?;
    if route.confluent || route.neutral.is_some() {
        super::registry_restore::preflight_kafka(config).await?;
    }
    let prepared = super::registry_restore::prepare(config, &route).await?;
    if route.confluent {
        restore_confluent_before_records(config).await?;
    }
    if let Some(prepared) = prepared {
        super::registry_restore::execute(config, prepared).await?;
    }
    Ok(())
}

async fn restore_confluent_before_records(config: &mut Config) -> Result<()> {
    let storage = kafka_backup_core::storage::create_backend(&config.storage)
        .map_err(|e| Error::storage(format!("Cannot open registry snapshot storage: {e}")))?;
    let cancel = CancellationToken::new();
    let restore = registry::restore(
        config,
        storage,
        registry::RestoreScope::BeforeRecords,
        cancel.clone(),
    );
    tokio::pin!(restore);
    let outcome = if let Some(shutdown) = crate::shutdown::current() {
        tokio::select! {
            biased;
            _ = shutdown => {
                cancel.cancel();
                let _ = restore.await;
                return Err(Error::core("Schema Registry restore interrupted; Kafka restore did not start"));
            }
            outcome = &mut restore => outcome,
        }
    } else {
        restore.await
    }.map_err(|e| Error::core(format!("Schema Registry restore failed: {e}")))?;
    if let Some(outcome) = outcome {
        if let Some(error) = outcome.error {
            return Err(Error::core(format!(
                "Schema Registry restore failed: {error}"
            )));
        }
        info!(report_key = ?outcome.report_key, id_rewrite = ?outcome.id_rewrite, "Schema Registry restore completed");
    }
    Ok(())
}

/// Validate the KafkaRestore spec
pub fn validate(restore: &KafkaRestore) -> Result<()> {
    // Validate backup reference
    if restore.spec.backup_ref.name.is_empty() && restore.spec.backup_ref.storage.is_none() {
        return Err(Error::validation(
            "Either backup name or direct storage reference must be specified",
        ));
    }

    // Validate kafka cluster
    if restore.spec.kafka_cluster.bootstrap_servers.is_empty() {
        return Err(Error::validation(
            "At least one bootstrap server must be specified",
        ));
    }

    // Validate PITR if specified
    if let Some(pitr) = &restore.spec.pitr {
        if let (Some(start), Some(end)) = (&pitr.start_timestamp, &pitr.end_timestamp) {
            if start >= end {
                return Err(Error::validation(
                    "PITR start timestamp must be before end timestamp",
                ));
            }
        }
    }

    if let Some(rate_limiting) = &restore.spec.rate_limiting {
        if rate_limiting.max_concurrent_partitions == 0 {
            return Err(Error::validation(
                "rateLimiting.maxConcurrentPartitions must be greater than 0",
            ));
        }
    }

    if restore.spec.produce_batch_size == 0 {
        return Err(Error::validation("produceBatchSize must be greater than 0"));
    }

    if ![-1, 0, 1].contains(&restore.spec.produce_acks) {
        return Err(Error::validation("produceAcks must be one of -1, 0, or 1"));
    }

    if restore.spec.produce_timeout_ms <= 0 {
        return Err(Error::validation("produceTimeoutMs must be greater than 0"));
    }

    validate_restore_target_safety(restore)?;

    for (topic, repartitioning) in &restore.spec.repartitioning {
        if repartitioning.target_partitions <= 0 {
            return Err(Error::validation(format!(
                "repartitioning.{}.targetPartitions must be greater than 0",
                topic
            )));
        }

        match repartitioning.strategy.as_str() {
            "murmur2" | "automatic" => {}
            other => {
                return Err(Error::validation(format!(
                    "Invalid repartitioning strategy '{}': must be one of: murmur2, automatic",
                    other
                )));
            }
        }
    }

    crate::adapters::validate_kafka_auth(&restore.spec.kafka_cluster, restore.spec.oauth.as_ref())?;

    if let Some(connection) = &restore.spec.kafka_cluster.connection {
        if connection.connections_per_broker == 0 {
            return Err(Error::validation(
                "kafkaCluster.connection.connectionsPerBroker must be greater than 0",
            ));
        }
    }

    Ok(())
}

fn validate_restore_target_safety(restore: &KafkaRestore) -> Result<()> {
    if restore_is_dry_run(&restore.spec) || restore.spec.purge_topics {
        return Ok(());
    }

    if restore.spec.topics.is_empty() {
        return Err(Error::validation(
            "KafkaRestore with spec.topics empty restores all backup topics to their original names without purgeTopics. \
             Set spec.purgeTopics=true to replace visible records in-place, or set spec.topics with spec.topicMapping \
             to restore into different target topics.",
        ));
    }

    let mut same_target_topics: Vec<&str> = restore
        .spec
        .topics
        .iter()
        .filter_map(|topic| {
            let target = restore
                .spec
                .topic_mapping
                .get(topic)
                .map(String::as_str)
                .unwrap_or(topic);

            (target == topic).then_some(topic.as_str())
        })
        .collect();

    if same_target_topics.is_empty() {
        return Ok(());
    }

    same_target_topics.sort_unstable();
    same_target_topics.dedup();

    Err(Error::validation(format!(
        "KafkaRestore would append records to existing topic name(s) without purgeTopics: {}. \
         Set spec.purgeTopics=true to replace visible records in-place, or set spec.topicMapping \
         to restore into different target topics.",
        same_target_topics.join(", ")
    )))
}

/// Monitor restore progress
pub async fn monitor_progress(
    restore: &KafkaRestore,
    client: &Client,
    namespace: &str,
) -> Result<Action> {
    let name = restore.name_any();

    // A restore runs inside the reconcile that started it, so a Running
    // restore this process did not start was interrupted (issue #98).
    match runs::running_state(KIND, &restore.metadata) {
        RunningState::Owned => {
            info!(name = %name, "Monitoring restore progress");
            Ok(Action::requeue(Duration::from_secs(5)))
        }
        RunningState::Interrupted => {
            let api: Api<KafkaRestore> = Api::namespaced(client.clone(), namespace);
            runs::mark_interrupted(&api, &name, "restore", restore.metadata.generation).await?;
            Ok(Action::await_change())
        }
    }
}

/// Execute a restore operation
pub async fn execute(restore: &KafkaRestore, client: &Client, namespace: &str) -> Result<Action> {
    let name = restore.name_any();
    let api: Api<KafkaRestore> = Api::namespaced(client.clone(), namespace);

    info!(name = %name, "Starting restore execution");
    runs::record_start(KIND, &restore.metadata);

    // Check if this is a dry run
    if restore_is_dry_run(&restore.spec) {
        info!(name = %name, "Dry run mode - validating restore parameters");
        return execute_dry_run(restore, client, namespace).await;
    }

    // Update status to Running
    let running_status = json!({
        "status": {
            "phase": "Running",
            "message": "Restore in progress",
            "startTime": Utc::now(),
            "observedGeneration": restore.metadata.generation,
        }
    });
    api.patch_status(
        &name,
        &PatchParams::apply("kafka-backup-operator"),
        &Patch::Merge(running_status),
    )
    .await?;

    // Create rollback snapshot if enabled
    if let Some(rollback) = &restore.spec.rollback {
        if rollback.snapshot_before_restore {
            info!(name = %name, "Creating pre-restore offset snapshot for rollback");
            // TODO: Create offset snapshot using kafka-backup-core
        }
    }

    // Execute restore. Offset reset, when requested, is handled inside
    // execute_restore_internal so the final status reflects the full workflow.
    let started_at = Instant::now();
    let restore_result = execute_restore_internal(restore, client, namespace).await;
    let elapsed = started_at.elapsed();

    match restore_result {
        Ok(result) => {
            info!(
                name = %name,
                records = result.records_restored,
                "Restore completed successfully"
            );

            // Update metrics
            metrics::RESTORES_TOTAL
                .with_label_values(&["success", namespace, &name])
                .inc();
            metrics::RESTORE_DURATION
                .with_label_values(&[namespace, &name])
                .observe(elapsed.as_secs_f64());

            let completed_status = json!({
                "status": {
                    "phase": "Completed",
                    "message": "Restore completed successfully",
                    "completionTime": Utc::now(),
                    "recordsRestored": result.records_restored,
                    "bytesRestored": result.bytes_restored,
                    "segmentsProcessed": result.segments_processed,
                    "progressPercent": 100,
                    "offsetMappingPath": result.offset_mapping_path,
                    "observedGeneration": restore.metadata.generation,
                    "conditions": [{
                        "type": "Ready",
                        "status": "True",
                        "lastTransitionTime": Utc::now(),
                        "reason": "RestoreSucceeded",
                        "message": "Restore completed successfully"
                    }]
                }
            });
            api.patch_status(
                &name,
                &PatchParams::apply("kafka-backup-operator"),
                &Patch::Merge(completed_status),
            )
            .await?;

            // Offset reset is handled during restore execution when configured.
            if let Some(offset_reset) = &restore.spec.offset_reset {
                if offset_reset.enabled {
                    info!(name = %name, "Post-restore offset reset completed with restore workflow");
                }
            }

            Ok(Action::await_change())
        }
        Err(e) => {
            metrics::RESTORES_TOTAL
                .with_label_values(&["failure", namespace, &name])
                .inc();

            // Check if auto-rollback is enabled
            if let Some(rollback) = &restore.spec.rollback {
                if rollback.auto_rollback_on_failure {
                    warn!(name = %name, "Auto-rollback enabled, attempting rollback");
                    // TODO: Trigger rollback
                }
            }

            let failed_status = json!({
                "status": {
                    "phase": "Failed",
                    "message": format!("Restore failed: {}", e),
                    "observedGeneration": restore.metadata.generation,
                    "conditions": [{
                        "type": "Ready",
                        "status": "False",
                        "lastTransitionTime": Utc::now(),
                        "reason": "RestoreFailed",
                        "message": e.to_string()
                    }]
                }
            });
            status::patch_status(&api, &name, failed_status).await?;

            Ok(Action::requeue(Duration::from_secs(300)))
        }
    }
}

/// Execute dry run validation
async fn execute_dry_run(
    restore: &KafkaRestore,
    client: &Client,
    namespace: &str,
) -> Result<Action> {
    let name = restore.name_any();
    let api: Api<KafkaRestore> = Api::namespaced(client.clone(), namespace);

    if restore.spec.kafka_cluster.oauth.is_some() {
        let kafka = crate::adapters::build_kafka_config(
            &restore.spec.kafka_cluster,
            restore.spec.oauth.as_ref(),
            client,
            namespace,
        )
        .await?;
        crate::adapters::to_core_target_kafka_config(&kafka, &[], None)
            .map_err(|e| Error::config(e.to_string()))?;
    }

    let apicurio = crate::adapters::apicurio_registry::resolve_apicurio(
        restore.spec.apicurio_registry.as_ref(),
        None,
    )
    .await?;
    let resolved = resolve_restore_registry(&restore.spec).await?;
    if let Some(resolved) = &resolved {
        resolved
            .registry
            .validate()
            .map_err(|e| Error::config(e.to_string()))?;
    }
    if resolved.is_some() || apicurio.is_some() || restore.spec.registry_restore.is_some() {
        let mut config = Config {
            mode: kafka_backup_core::config::Mode::Restore,
            backup_id: String::new(),
            source: None,
            target: None,
            storage: kafka_backup_core::storage::StorageBackendConfig::Filesystem {
                path: ".".into(),
            },
            backup: None,
            restore: None,
            offset_storage: None,
            metrics: None,
            oauth: None,
            schema_registry: None,
            apicurio_registry: apicurio,
            registry_restore: restore.spec.registry_restore.as_ref().map(Into::into),
        };
        crate::adapters::configure_auth(&mut config, None, resolved.as_ref())
            .map_err(|e| Error::config(e.to_string()))?;
        super::registry_restore::route(&config)?;
    }

    // TODO: Validate backup exists and is accessible
    // TODO: Validate target cluster is reachable
    // TODO: Validate topics can be created/written to

    let status = json!({
        "status": {
            "phase": "Completed",
            "message": "Dry run validation passed",
            "observedGeneration": restore.metadata.generation,
            "conditions": [{
                "type": "Ready",
                "status": "True",
                "lastTransitionTime": Utc::now(),
                "reason": "DryRunPassed",
                "message": "Restore validation completed successfully"
            }]
        }
    });
    api.patch_status(
        &name,
        &PatchParams::apply("kafka-backup-operator"),
        &Patch::Merge(status),
    )
    .await?;

    Ok(Action::await_change())
}

/// Internal restore execution result
struct RestoreResult {
    records_restored: u64,
    bytes_restored: u64,
    segments_processed: u64,
    offset_mapping_path: Option<String>,
}

/// Execute the actual restore using kafka-backup-core library
async fn execute_restore_internal(
    restore: &KafkaRestore,
    client: &Client,
    namespace: &str,
) -> Result<RestoreResult> {
    let name = restore.name_any();

    info!(name = %name, "Building restore configuration");

    // 1. Build resolved configuration from CRD spec
    let resolved_config = build_restore_config(restore, client, namespace).await?;

    // 2. Resolve the backup source to get storage config and backup ID
    let (backup_id, storage) =
        resolve_backup_source(&resolved_config.backup_source, client, namespace).await?;

    info!(
        name = %name,
        backup_id = %backup_id,
        topics = ?resolved_config.topics,
        "Starting restore engine"
    );

    // 2b. Create TLS file manager if TLS is configured
    let tls_manager = if let Some(tls) = &resolved_config.kafka.tls {
        let tls_dir = default_tls_dir("KafkaRestore", namespace, &name);
        Some(TlsFileManager::new(tls, &tls_dir)?)
    } else {
        None
    };

    // 3. Convert to kafka-backup-core Config
    let mut core_config =
        to_core_restore_config(&resolved_config, &backup_id, &storage, tls_manager.as_ref())
            .map_err(|e| Error::Core(format!("Failed to build core config: {}", e)))?;

    let offset_mapping_path = core_config
        .restore
        .as_ref()
        .and_then(|restore| restore.offset_report.clone())
        .map(|path| path.display().to_string());

    if let Some(path) = offset_mapping_path.as_deref() {
        if let Some(parent) = std::path::Path::new(path).parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
    }

    restore_registry_before_records(&mut core_config).await?;

    let run_three_phase = core_config
        .restore
        .as_ref()
        .is_some_and(|restore| restore.reset_consumer_offsets || restore.auto_consumer_groups);

    let report = if run_three_phase {
        let orchestrator = ThreePhaseRestore::new(core_config)
            .map_err(|e| Error::Core(format!("Failed to create restore orchestrator: {}", e)))?;
        let three_phase_report = orchestrator
            .run_all_phases()
            .await
            .map_err(|e| Error::Core(format!("Three-phase restore execution failed: {}", e)))?;
        three_phase_report.restore_report
    } else {
        // 4. Create the restore engine (sync constructor)
        let engine = RestoreEngine::new(core_config)
            .map_err(|e| Error::Core(format!("Failed to create restore engine: {}", e)))?;

        // 5. Get progress receiver for monitoring
        let mut progress_rx = engine.progress_receiver();

        // Spawn progress monitoring task
        let name_clone = name.clone();
        tokio::spawn(async move {
            while let Ok(progress) = progress_rx.recv().await {
                info!(
                    name = %name_clone,
                    records = progress.records_restored,
                    percentage = progress.percentage,
                    throughput = progress.throughput_records_per_sec,
                    "Restore progress"
                );
            }
        });

        // Stop the engine gracefully when the operator is asked to shut down
        // (issue #79), instead of being cut off mid-run.
        let stop_forwarder = crate::shutdown::current().map(|shutdown| {
            let handle = engine.shutdown_handle();
            let name = name.clone();
            tokio::spawn(async move {
                shutdown.await;
                info!(name = %name, "Operator shutting down; stopping the running restore engine");
                let _ = handle.send(());
            })
        });

        // 6. Run the restore
        let run_result = engine.run().await;
        if let Some(task) = stop_forwarder {
            task.abort();
        }
        run_result.map_err(|e| Error::Core(format!("Restore execution failed: {}", e)))?
    };

    info!(
        name = %name,
        backup_id = %backup_id,
        records = report.records_restored,
        bytes = report.bytes_restored,
        "Restore completed successfully"
    );

    Ok(RestoreResult {
        records_restored: report.records_restored,
        bytes_restored: report.bytes_restored,
        segments_processed: report.segments_processed,
        offset_mapping_path,
    })
}

/// Resolve backup source to get backup ID and storage configuration
async fn resolve_backup_source(
    source: &ResolvedBackupSource,
    client: &Client,
    _namespace: &str,
) -> Result<(String, ResolvedStorage)> {
    match source {
        ResolvedBackupSource::Storage { storage, backup_id } => {
            // Direct storage reference - use provided backup_id or generate one
            let resolved_id = backup_id
                .clone()
                .unwrap_or_else(|| format!("restore-{}", Utc::now().format("%Y%m%d-%H%M%S")));
            Ok((resolved_id, storage.clone()))
        }
        ResolvedBackupSource::BackupResource {
            name,
            namespace: backup_ns,
            backup_id,
        } => {
            // Reference to a KafkaBackup resource - fetch it to get storage config
            let api: Api<KafkaBackup> = Api::namespaced(client.clone(), backup_ns);
            let backup = api.get(name).await.map_err(|e| {
                Error::BackupNotFound(format!("Failed to fetch KafkaBackup '{}': {}", name, e))
            })?;

            // Use provided backup_id or latest from status
            let resolved_backup_id = backup_id.clone().unwrap_or_else(|| {
                backup
                    .status
                    .as_ref()
                    .and_then(|s| s.backup_id.clone())
                    .unwrap_or_else(|| format!("{}-latest", name))
            });

            // Build storage config from the backup's storage spec
            let storage =
                crate::adapters::build_storage_config(&backup.spec.storage, client, backup_ns)
                    .await?;

            Ok((resolved_backup_id, storage))
        }
    }
}

/// Update status to Failed
pub async fn update_status_failed(
    restore: &KafkaRestore,
    client: &Client,
    namespace: &str,
    error_message: &str,
) -> Result<()> {
    let name = restore.name_any();
    let api: Api<KafkaRestore> = Api::namespaced(client.clone(), namespace);

    let status = json!({
        "status": {
            "phase": "Failed",
            "message": error_message,
            "observedGeneration": restore.metadata.generation,
            "conditions": [{
                "type": "Ready",
                "status": "False",
                "lastTransitionTime": Utc::now(),
                "reason": "ValidationFailed",
                "message": error_message
            }]
        }
    });

    status::patch_status(&api, &name, status).await
}

#[cfg(test)]
mod registry_tests {
    use super::*;

    fn write_kafka_archive(root: &std::path::Path, with_headers: bool) -> std::path::PathBuf {
        use kafka_backup_core::{
            manifest::{BackupManifest, BackupRecord, RecordHeader, SegmentMetadata},
            offset_headers,
        };

        let key = "test/orders/0/segment.json";
        let segment_path = root.join(key);
        std::fs::create_dir_all(segment_path.parent().unwrap()).unwrap();
        let headers = if with_headers {
            vec![
                RecordHeader {
                    key: offset_headers::X_ORIGINAL_OFFSET.into(),
                    value: Some(7i64.to_le_bytes().to_vec()),
                },
                RecordHeader {
                    key: offset_headers::X_ORIGINAL_TIMESTAMP.into(),
                    value: Some(1000i64.to_le_bytes().to_vec()),
                },
            ]
        } else {
            Vec::new()
        };
        let records = vec![BackupRecord {
            key: None,
            value: Some(b"order".to_vec()),
            headers,
            timestamp: 1000,
            offset: 7,
        }];
        std::fs::write(&segment_path, serde_json::to_vec(&records).unwrap()).unwrap();
        let mut manifest = BackupManifest::new("test".into());
        manifest.source_cluster_id = Some("source".into());
        manifest
            .get_or_create_topic("orders")
            .get_or_create_partition(0)
            .segments
            .push(SegmentMetadata {
                key: key.into(),
                start_offset: 7,
                end_offset: 7,
                start_timestamp: 1000,
                end_timestamp: 1000,
                record_count: 1,
                uncompressed_size: 0,
                compressed_size: 0,
                sha256: String::new(),
                uploaded_at: 0,
                covered_start_offset: None,
                covered_end_offset: None,
                control_records_skipped: 0,
                aborted_records_dropped: 0,
            });
        std::fs::write(
            root.join("test/manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        segment_path
    }

    #[tokio::test]
    async fn kafka_preflight_blocks_confluent_writes_but_allows_valid_archive() {
        use http_body_util::Full;
        use hyper::{body::Bytes, server::conn::http1, service::service_fn, Method, Response};
        use hyper_util::rt::TokioIo;
        use std::{
            convert::Infallible,
            sync::{
                atomic::{AtomicUsize, Ordering},
                Arc,
            },
        };

        crate::install_crypto_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let writes = Arc::new(AtomicUsize::new(0));
        let mock = tokio::spawn({
            let writes = writes.clone();
            async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let writes = writes.clone();
                    tokio::spawn(http1::Builder::new().serve_connection(
                        TokioIo::new(socket),
                        service_fn(move |request| {
                            if request.method() != Method::GET {
                                writes.fetch_add(1, Ordering::SeqCst);
                            }
                            let body = match request.uri().path() {
                                "/subjects" => "[]",
                                "/config" => r#"{"compatibilityLevel":"BACKWARD"}"#,
                                "/mode" => r#"{"mode":"READWRITE"}"#,
                                _ => "{}",
                            };
                            async move {
                                Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                                    body.as_bytes(),
                                ))))
                            }
                        }),
                    ));
                }
            }
        });

        for case in [
            "headers",
            "corrupt",
            "missing-segment",
            "missing-manifest",
            "corrupt-with-skip",
            "valid",
            "valid-with-skip",
            "valid-with-recovery",
        ] {
            let root = tempfile::tempdir().unwrap();
            let segment = write_kafka_archive(root.path(), case == "valid-with-recovery");
            let mut config: Config = serde_json::from_value(json!({
                "mode": "restore",
                "backup_id": "test",
                "target": {"bootstrap_servers": ["unused:9092"]},
                "restore": {},
                "storage": {"backend": "filesystem", "path": root.path()},
                "schema_registry": {
                    "url": url,
                    "connection": {"max_retries": 0},
                    "restore": {"strategy": "preserve_ids"}
                }
            }))
            .unwrap();
            let storage = kafka_backup_core::storage::create_backend(&config.storage).unwrap();
            registry::snapshot(&config, storage).await.unwrap();
            match case {
                "headers" | "valid-with-skip" | "corrupt-with-skip" | "valid-with-recovery" => {
                    let options = config.restore.as_mut().unwrap();
                    options.reset_consumer_offsets = true;
                    options.consumer_groups = vec!["orders-consumer".into()];
                    if case.ends_with("skip") {
                        options.header_preflight =
                            kafka_backup_core::config::HeaderPreflightMode::Skip;
                    }
                    if case == "corrupt-with-skip" {
                        std::fs::write(segment, b"invalid JSON").unwrap();
                    }
                }
                "corrupt" => std::fs::write(segment, b"invalid JSON").unwrap(),
                "missing-segment" => std::fs::remove_file(segment).unwrap(),
                "missing-manifest" => {
                    std::fs::remove_file(root.path().join("test/manifest.json")).unwrap()
                }
                _ => {}
            }
            let before = writes.load(Ordering::SeqCst);
            let result = restore_registry_before_records(&mut config).await;
            if case.starts_with("valid") {
                result.unwrap();
                assert!(writes.load(Ordering::SeqCst) > before);
                assert!(!config.restore.as_ref().unwrap().dry_run);
                if case == "valid-with-skip" {
                    let options = config.restore.as_ref().unwrap();
                    assert!(options.reset_consumer_offsets);
                    assert_eq!(
                        options.header_preflight,
                        kafka_backup_core::config::HeaderPreflightMode::Skip
                    );
                } else if case == "valid-with-recovery" {
                    assert!(config.restore.as_ref().unwrap().reset_consumer_offsets);
                }
            } else {
                let error = result.expect_err(case);
                assert!(
                    error.to_string().contains("Kafka preflight failed"),
                    "{case}: {error}"
                );
                assert_eq!(writes.load(Ordering::SeqCst), before, "{case}");
                if case == "headers" {
                    assert!(error.to_string().contains("header"), "{error}");
                }
            }
        }
        mock.abort();
    }

    #[tokio::test]
    async fn registry_free_restore_does_not_run_additional_preflight() {
        let root = tempfile::tempdir().unwrap();
        let mut config: Config = serde_json::from_value(json!({
            "mode": "restore",
            "backup_id": "missing",
            "target": {"bootstrap_servers": ["unused:9092"]},
            "storage": {"backend": "filesystem", "path": root.path()}
        }))
        .unwrap();
        restore_registry_before_records(&mut config).await.unwrap();
    }

    #[tokio::test]
    async fn restore_registry_failure_prevents_record_restore_handoff() {
        crate::install_crypto_provider();
        let storage = tempfile::tempdir().unwrap();
        let mut config: Config = serde_json::from_value(json!({
            "mode": "restore",
            "backup_id": "missing",
            "target": {"bootstrap_servers": ["unused:9092"]},
            "storage": {"backend": "filesystem", "path": storage.path()},
            "schema_registry": {"url": "http://127.0.0.1:1", "restore": {"strategy": "into_existing"}}
        }))
        .unwrap();
        let manifest = kafka_backup_core::manifest::BackupManifest::new("missing".into());
        std::fs::create_dir_all(storage.path().join("missing")).unwrap();
        std::fs::write(
            storage.path().join("missing/manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let error = restore_registry_before_records(&mut config)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("Schema Registry restore failed"));
    }
}
