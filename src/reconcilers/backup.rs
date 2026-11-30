//! KafkaBackup reconciler
//!
//! Handles the business logic for backup operations including:
//! - Spec validation
//! - Schedule checking
//! - Backup execution
//! - Status updates

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use cron::Schedule;
use kafka_backup_core::backup::BackupEngine;
use kafka_backup_core::metrics::{MetricsReport, PrometheusMetrics};
use kafka_backup_core::{
    config::Config, schema_registry::run as registry, storage::StorageBackend,
};
use kube::{
    api::{Patch, PatchParams},
    runtime::controller::Action,
    Api, Client, ResourceExt,
};
use serde_json::json;
use std::str::FromStr;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::status;
use crate::adapters::{
    build_backup_config, default_tls_dir, to_core_backup_config, ResolvedBackupConfig,
    ResolvedStorage, TlsFileManager,
};
use crate::crd::KafkaBackup;
use crate::error::{Error, Result};
use crate::metrics;
use crate::reconcilers::retention::{self, RetentionReport};
use crate::reconcilers::runs::{self, RunningState};

const KIND: &str = "KafkaBackup";

/// Process-local guard recording the most recent wall-clock time at which
/// this operator fired a scheduled backup for each `{namespace}/{name}`.
///
/// Purpose: the `status.lastScheduleTime` field written by `execute_backup`
/// is the durable, cross-restart anchor, but it lives in the reflector cache
/// and is subject to watch-stream propagation lag (observed ~30-50ms in a
/// local minikube). For backups that complete faster than that window (e.g.
/// incremental / no-op snapshot passes), a second reconcile can fire before
/// the cache sees the tentative marker and re-enter `execute_backup`. This
/// in-memory map is consulted as a strictly-narrower filter on top of the
/// CRD-anchored decision in [`should_run_backup`] and closes that residual
/// race without adding a direct API round-trip to every reconcile.
fn scheduler_guard() -> &'static Mutex<HashMap<String, DateTime<Utc>>> {
    static GUARD: OnceLock<Mutex<HashMap<String, DateTime<Utc>>>> = OnceLock::new();
    GUARD.get_or_init(|| Mutex::new(HashMap::new()))
}

fn guard_key(namespace: &str, name: &str) -> String {
    format!("{}/{}", namespace, name)
}

/// Validate the KafkaBackup spec
pub fn validate(backup: &KafkaBackup) -> Result<()> {
    // Validate topics
    if backup.spec.topics.is_empty() {
        return Err(Error::validation("At least one topic must be specified"));
    }
    crate::topics::validate_exclude_topics(&backup.spec.topics, &backup.spec.exclude_topics)?;

    // Validate kafka cluster
    if backup.spec.kafka_cluster.bootstrap_servers.is_empty() {
        return Err(Error::validation(
            "At least one bootstrap server must be specified",
        ));
    }

    // Validate storage configuration
    validate_storage(&backup.spec.storage)?;

    // Validate schedule if provided
    if let Some(schedule) = &backup.spec.schedule {
        Schedule::from_str(schedule).map_err(|e| {
            Error::validation(format!("Invalid cron schedule '{}': {}", schedule, e))
        })?;
    }

    // Validate compression
    match backup.spec.compression.as_str() {
        "none" | "lz4" | "zstd" => {}
        other => {
            return Err(Error::validation(format!(
                "Invalid compression '{}': must be one of: none, lz4, zstd",
                other
            )));
        }
    }

    // Validate compression level for zstd
    if backup.spec.compression == "zstd"
        && (backup.spec.compression_level < 1 || backup.spec.compression_level > 22)
    {
        return Err(Error::validation(format!(
            "Invalid zstd compression level {}: must be between 1 and 22",
            backup.spec.compression_level
        )));
    }

    if backup.spec.segment_max_bytes == 0 {
        return Err(Error::validation("segmentMaxBytes must be greater than 0"));
    }

    if backup.spec.segment_max_interval_ms == 0 {
        return Err(Error::validation(
            "segmentMaxIntervalMs must be greater than 0",
        ));
    }

    if backup.spec.continuous && backup.spec.stop_at_current_offsets {
        return Err(Error::validation(
            "continuous and stopAtCurrentOffsets cannot both be true",
        ));
    }

    if let Some(rate_limiting) = &backup.spec.rate_limiting {
        if rate_limiting.max_concurrent_partitions == 0 {
            return Err(Error::validation(
                "rateLimiting.maxConcurrentPartitions must be greater than 0",
            ));
        }
    }

    crate::adapters::validate_kafka_auth(&backup.spec.kafka_cluster, backup.spec.oauth.as_ref())?;

    if let Some(connection) = &backup.spec.kafka_cluster.connection {
        if connection.connections_per_broker == 0 {
            return Err(Error::validation(
                "kafkaCluster.connection.connectionsPerBroker must be greater than 0",
            ));
        }
    }

    retention::validate_retention(backup.spec.retention.as_ref())?;

    Ok(())
}

/// Validate storage configuration
fn validate_storage(storage: &crate::crd::StorageSpec) -> Result<()> {
    match storage.storage_type.as_str() {
        "pvc" => {
            if storage.pvc.is_none() {
                return Err(Error::validation(
                    "PVC storage selected but pvc configuration is missing",
                ));
            }
        }
        "s3" => {
            if storage.s3.is_none() {
                return Err(Error::validation(
                    "S3 storage selected but s3 configuration is missing",
                ));
            }
        }
        "azure" => {
            let azure = storage.azure.as_ref().ok_or_else(|| {
                Error::validation("Azure storage selected but azure configuration is missing")
            })?;
            // The adapter supports workload identity, service principal, SAS token,
            // account key, and default credential fallback.
            if azure.credentials_secret.is_some()
                && (azure.sas_token_secret.is_some()
                    || azure.service_principal_secret.is_some()
                    || azure.use_workload_identity)
            {
                return Err(Error::validation(
                    "Azure storage authentication methods are mutually exclusive",
                ));
            }
            if azure.sas_token_secret.is_some()
                && (azure.service_principal_secret.is_some() || azure.use_workload_identity)
            {
                return Err(Error::validation(
                    "Azure storage authentication methods are mutually exclusive",
                ));
            }
            if azure.service_principal_secret.is_some() && azure.use_workload_identity {
                return Err(Error::validation(
                    "Azure storage authentication methods are mutually exclusive",
                ));
            }
        }
        "gcs" => {
            let gcs = storage.gcs.as_ref().ok_or_else(|| {
                Error::validation("GCS storage selected but gcs configuration is missing")
            })?;
            gcs.validate_auth()?;
        }
        other => {
            return Err(Error::validation(format!(
                "Invalid storage type '{}': must be one of: pvc, s3, azure, gcs",
                other
            )));
        }
    }
    Ok(())
}

/// Check if a backup should run based on the schedule
pub async fn check_schedule(
    backup: &KafkaBackup,
    client: &Client,
    namespace: &str,
) -> Result<Action> {
    let name = backup.name_any();

    // No schedule: a one-shot (or continuous) backup runs once per generation.
    let Some(schedule_str) = &backup.spec.schedule else {
        return match one_shot_backup_decision(backup) {
            OneShotBackup::Run => execute_backup(backup, client, namespace).await,
            OneShotBackup::Interrupted => {
                let api: Api<KafkaBackup> = Api::namespaced(client.clone(), namespace);
                runs::mark_interrupted(&api, &name, "backup", backup.metadata.generation).await?;
                Ok(Action::await_change())
            }
            OneShotBackup::Wait => Ok(Action::await_change()),
        };
    };

    // Parse schedule
    let schedule = Schedule::from_str(schedule_str)
        .map_err(|e| Error::validation(format!("Invalid cron schedule: {}", e)))?;

    let now = Utc::now();

    // Primary decision: CRD `status.lastScheduleTime` (survives restart).
    let mut should_run = should_run_backup(backup, &schedule, now);

    // Defence in depth: process-local guard overrides the cache-based
    // decision when the current cron tick was already fired in-process.
    // Required because the reflector cache can lag the `Running` status
    // patch by tens of milliseconds — long enough for a very fast backup to
    // complete and re-enter reconcile before the cache catches up.
    let key = guard_key(namespace, &name);
    if should_run {
        if let Some(last_fired) = scheduler_guard().lock().unwrap().get(&key).copied() {
            if schedule
                .after(&last_fired)
                .next()
                .map(|next_tick| next_tick > now)
                .unwrap_or(true)
            {
                debug!(
                    name = %name,
                    last_fired = %last_fired,
                    "In-memory guard indicates current tick already fired; deferring"
                );
                should_run = false;
            }
        }
    }

    if should_run {
        // Record the fire BEFORE calling execute_backup so a racing
        // reconcile triggered by our own Running patch is correctly filtered
        // above even if it reads a stale cache.
        scheduler_guard().lock().unwrap().insert(key, now);
        info!(name = %name, "Scheduled backup time reached, executing backup");
        return execute_backup(backup, client, namespace).await;
    }

    // Calculate next run time
    let next_run = schedule
        .upcoming(Utc)
        .next()
        .unwrap_or_else(|| now + chrono::Duration::hours(1));

    // Requeue for next scheduled backup
    let duration_until_next = (next_run - now).to_std().unwrap_or(Duration::from_secs(60));
    let requeue_duration = duration_until_next.min(Duration::from_secs(300)); // Max 5 minutes

    Ok(Action::requeue(requeue_duration))
}

/// What to do with a backup that has no schedule (one-shot or continuous).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OneShotBackup {
    /// Not run yet for this generation.
    Run,
    /// `Running`, but no run of this process: the process that ran it died
    /// (issue #98). Reported as failed, not resumed.
    Interrupted,
    /// Done, or still running in (or just finished by) this process.
    Wait,
}

pub fn one_shot_backup_decision(backup: &KafkaBackup) -> OneShotBackup {
    match backup
        .status
        .as_ref()
        .and_then(|status| status.phase.as_deref())
    {
        Some("Completed" | "Failed") => OneShotBackup::Wait,
        Some("Running") => match runs::running_state(KIND, &backup.metadata) {
            RunningState::Owned => OneShotBackup::Wait,
            RunningState::Interrupted => OneShotBackup::Interrupted,
        },
        _ => OneShotBackup::Run,
    }
}

/// Determine if a scheduled backup tick is due.
///
/// Uses `status.lastScheduleTime` as the monotonic anchor — this is written
/// tentatively in the `Running` status patch before the engine runs, so it is
/// present in the reflector cache even when a subsequent reconcile fires
/// before the terminal `Completed`/`Failed` patch has propagated. This closes
/// the read-your-own-writes race that caused issue #93.
///
/// Fallback chain for the anchor:
/// 1. `status.lastScheduleTime` — authoritative once a tick has started.
/// 2. `metadata.creationTimestamp` — cold-start anchor; ensures the resource
///    does not fire immediately on creation regardless of where the clock sits
///    inside the current cron interval.
/// 3. `now` — safety net; returns `false` for degenerate schedules.
fn should_run_backup(backup: &KafkaBackup, schedule: &Schedule, now: DateTime<Utc>) -> bool {
    let anchor = backup
        .status
        .as_ref()
        .and_then(|s| s.last_schedule_time)
        .or_else(|| {
            backup.metadata.creation_timestamp.as_ref().and_then(|t| {
                DateTime::<Utc>::from_timestamp(t.0.as_second(), t.0.subsec_nanosecond() as u32)
            })
        })
        .unwrap_or(now);

    schedule
        .after(&anchor)
        .next()
        .map(|next_tick| next_tick <= now)
        .unwrap_or(false)
}

/// Whether runs of this backup resume one backup set instead of each
/// writing a standalone full backup.
///
/// The engine resumes from `{backup_id}/offsets.db` and merges into
/// `{backup_id}/manifest.json`, so this is exactly the set of backups that
/// must keep one backup ID across runs (issue #94): checkpointing is on and
/// the backup is not continuous. A continuous backup is a single long-running
/// engine that tracks offsets itself; each (re)start is a new backup set.
/// This is the same predicate core uses for its incremental one-shot mode
/// (`offset_storage` set and `continuous: false`) and the one the Strimzi
/// operator applies.
pub fn is_incremental(backup: &KafkaBackup) -> bool {
    !backup.spec.continuous
        && backup
            .spec
            .checkpoint
            .as_ref()
            .is_some_and(|checkpoint| checkpoint.enabled)
}

/// The backup set a run of this backup writes to.
///
/// Incremental backups (see [`is_incremental`]) always use the resource name,
/// so every run finds the checkpoint and manifest the previous run stored.
/// Any other run gets its own `{name}-{YYYYMMDD-HHMMSS}` set, which is the
/// form retention recognises as operator-owned.
pub fn backup_id_for(backup: &KafkaBackup, now: DateTime<Utc>) -> String {
    let name = backup.name_any();
    if is_incremental(backup) {
        name
    } else {
        format!("{}-{}", name, now.format("%Y%m%d-%H%M%S"))
    }
}

/// Execute a backup operation
async fn execute_backup(backup: &KafkaBackup, client: &Client, namespace: &str) -> Result<Action> {
    let name = backup.name_any();
    let api: Api<KafkaBackup> = Api::namespaced(client.clone(), namespace);

    info!(name = %name, "Starting backup execution");
    runs::record_start(KIND, &backup.metadata);

    // Tentative anchor: write `lastScheduleTime` BEFORE the engine runs so the
    // reflector cache always has something to scheduler-anchor against on the
    // next reconcile. Without this, back-to-back reconciles driven by the
    // `Running` and `Completed` status events race the cache and re-execute
    // the same tick (issue #93).
    let running_status = json!({
        "status": {
            "phase": "Running",
            "message": "Backup in progress",
            "lastScheduleTime": Utc::now(),
            "observedGeneration": backup.metadata.generation,
        }
    });
    api.patch_status(
        &name,
        &PatchParams::apply("kafka-backup-operator"),
        &Patch::Merge(running_status),
    )
    .await?;

    let started_at = Instant::now();
    let backup_result = execute_backup_internal(backup, client, namespace).await;
    let elapsed = started_at.elapsed();

    match backup_result {
        Ok(result) => {
            info!(name = %name, records = result.records_processed, bytes = result.bytes_processed, "Backup completed successfully");

            // Update metrics
            metrics::BACKUPS_TOTAL
                .with_label_values(&["success", namespace, &name])
                .inc();
            metrics::BACKUP_SIZE_BYTES
                .with_label_values(&[namespace, &name])
                .set(result.bytes_processed as f64);
            metrics::BACKUP_RECORDS
                .with_label_values(&[namespace, &name])
                .set(result.records_processed as f64);
            metrics::BACKUP_DURATION
                .with_label_values(&[namespace, &name])
                .observe(elapsed.as_secs_f64());

            // Calculate next scheduled backup
            let next_backup = backup.spec.schedule.as_ref().and_then(|s| {
                Schedule::from_str(s)
                    .ok()
                    .and_then(|sched| sched.upcoming(Utc).next())
            });

            let mut completed_status = json!({
                "status": {
                    "phase": "Completed",
                    "message": "Backup completed successfully",
                    "lastBackupTime": Utc::now(),
                    "nextScheduledBackup": next_backup,
                    "recordsProcessed": result.records_processed,
                    "bytesProcessed": result.bytes_processed,
                    "segmentsCompleted": result.segments_completed,
                    "backupId": result.backup_id,
                    "resumable": is_incremental(backup),
                    "observedGeneration": backup.metadata.generation,
                    "conditions": [{
                        "type": "Ready",
                        "status": "True",
                        "lastTransitionTime": Utc::now(),
                        "reason": "BackupSucceeded",
                        "message": "Backup completed successfully"
                    }]
                }
            });

            if let Some(status) = completed_status
                .get_mut("status")
                .and_then(|s| s.as_object_mut())
            {
                if let Some(retention) = &result.retention {
                    status.insert("lastRetentionTime".to_string(), json!(Utc::now()));
                    status.insert(
                        "retentionInspectedBackups".to_string(),
                        json!(retention.inspected_backups),
                    );
                    status.insert(
                        "retentionEligibleBackups".to_string(),
                        json!(retention.eligible_backups),
                    );
                    status.insert(
                        "retentionDeletedBackups".to_string(),
                        json!(retention.deleted_backups),
                    );
                    status.insert(
                        "retentionReclaimedBytes".to_string(),
                        json!(retention.reclaimed_bytes),
                    );
                    status.insert("retentionDryRun".to_string(), json!(retention.dry_run));
                    status.insert("retentionError".to_string(), json!(null));
                }

                if let Some(retention_error) = &result.retention_error {
                    status.insert("retentionError".to_string(), json!(retention_error));
                }
            }

            api.patch_status(
                &name,
                &PatchParams::apply("kafka-backup-operator"),
                &Patch::Merge(completed_status),
            )
            .await?;

            // Requeue for next scheduled backup
            if backup.spec.schedule.is_some() {
                Ok(Action::requeue(Duration::from_secs(60)))
            } else {
                Ok(Action::await_change())
            }
        }
        Err(e) => {
            metrics::BACKUPS_TOTAL
                .with_label_values(&["failure", namespace, &name])
                .inc();

            let failed_status = json!({
                "status": {
                    "phase": "Failed",
                    "message": format!("Backup failed: {}", e),
                    "observedGeneration": backup.metadata.generation,
                    "conditions": [{
                        "type": "Ready",
                        "status": "False",
                        "lastTransitionTime": Utc::now(),
                        "reason": "BackupFailed",
                        "message": e.to_string()
                    }]
                }
            });
            status::patch_status(&api, &name, failed_status).await?;

            // Retry after delay
            Ok(Action::requeue(Duration::from_secs(300)))
        }
    }
}

/// Internal backup execution result
struct BackupResult {
    backup_id: String,
    records_processed: u64,
    bytes_processed: u64,
    segments_completed: u64,
    retention: Option<RetentionReport>,
    retention_error: Option<String>,
}

/// Whether this backup should feed kafka-backup-core runtime metrics.
///
/// Omitting `spec.metrics` entirely leaves collection on, matching the `enabled`
/// field's own default; set `spec.metrics.enabled: false` to opt out. The
/// endpoint is protected from cardinality growth by the shared registry's
/// partition label cap rather than by leaving metrics off.
fn core_metrics_enabled(resolved: &ResolvedBackupConfig) -> bool {
    resolved
        .metrics
        .as_ref()
        .map(|metrics| metrics.enabled)
        .unwrap_or(true)
}

async fn snapshot_registry(config: &Config, storage: &Arc<dyn StorageBackend>) -> Result<()> {
    let options = registry::enabled(config)
        .expect("enabled snapshot")
        .backup_options();
    match registry::snapshot(config, Arc::clone(storage)).await {
        Ok(manifest) => {
            info!(backup_id = %config.backup_id, subjects = manifest.subjects_count, "Schema Registry snapshot completed");
            Ok(())
        }

        Err(error) => {
            warn!(backup_id = %config.backup_id, %error, "Schema Registry snapshot failed");
            if options.fail_on_partial {
                Err(Error::core(format!(
                    "Schema Registry snapshot failed: {error}"
                )))
            } else {
                Ok(())
            }
        }
    }
}

fn enabled_apicurio(
    config: &Config,
) -> Option<&kafka_backup_core::apicurio_registry::ApicurioRegistryConfig> {
    config
        .apicurio_registry
        .as_ref()
        .filter(|registry| registry.enabled)
}

async fn snapshot_apicurio(config: &Config, storage: &Arc<dyn StorageBackend>) -> Result<()> {
    let options = enabled_apicurio(config)
        .expect("enabled Apicurio snapshot")
        .backup_options();
    match kafka_backup_core::apicurio_registry::snapshot(config, Arc::clone(storage)).await {
        Ok(manifest) => {
            info!(backup_id = %config.backup_id, artifacts = manifest.artifacts_count, "Apicurio Registry snapshot completed");
            Ok(())
        }
        Err(error) => {
            warn!(backup_id = %config.backup_id, %error, "Apicurio Registry snapshot failed");
            if options.fail_on_partial {
                Err(Error::core(format!(
                    "Apicurio Registry snapshot failed: {error}"
                )))
            } else {
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod registry_tests {
    use super::*;

    #[tokio::test]
    async fn snapshot_writes_to_backup_storage_and_honors_fail_on_partial() {
        use http_body_util::Full;
        use hyper::{body::Bytes, server::conn::http1, service::service_fn, Response};
        use hyper_util::rt::TokioIo;
        use kafka_backup_core::schema_registry::SchemaRegistryConfig;
        use std::{
            convert::Infallible,
            sync::atomic::{AtomicBool, Ordering},
        };
        use tokio::net::TcpListener;

        crate::install_crypto_provider();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let fail = Arc::new(AtomicBool::new(false));
        let mock = tokio::spawn({
            let fail = fail.clone();
            async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let fail = fail.clone();
                    tokio::spawn(http1::Builder::new().serve_connection(
                        TokioIo::new(socket),
                        service_fn(move |request| {
                            let (status, body) = if fail.load(Ordering::Relaxed) {
                                (400, r#"{"error_code":400,"message":"test rejection"}"#)
                            } else {
                                match request.uri().path() {
                                    "/subjects" => (200, "[]"),
                                    "/config" => (200, r#"{"compatibilityLevel":"BACKWARD"}"#),
                                    "/mode" => (200, r#"{"mode":"READWRITE"}"#),
                                    "/apis/registry/v3/groups" => {
                                        (200, r#"{"count":0,"groups":[]}"#)
                                    }
                                    "/apis/registry/v3/groups/default/artifacts" => {
                                        (200, r#"{"count":0,"artifacts":[]}"#)
                                    }
                                    "/apis/registry/v3/admin/rules" => (200, "[]"),
                                    _ => (404, "{}"),
                                }
                            };
                            async move {
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(status)
                                        .body(Full::new(Bytes::from_static(body.as_bytes())))
                                        .unwrap(),
                                )
                            }
                        }),
                    ));
                }
            }
        });
        let root = tempfile::tempdir().unwrap();
        let mut config: Config = serde_json::from_value(json!({
            "mode": "backup", "backup_id": "test",
            "storage": {"backend": "filesystem", "path": root.path()},
        }))
        .unwrap();
        config.schema_registry = Some(SchemaRegistryConfig::new(&url));
        let mut apicurio = kafka_backup_core::apicurio_registry::ApicurioRegistryConfig::new(url);
        apicurio.backup = Some(
            kafka_backup_core::apicurio_registry::config::ApicurioBackupOptions {
                include_export: false,
                ..Default::default()
            },
        );
        config.apicurio_registry = Some(apicurio);
        let storage = kafka_backup_core::storage::create_backend(&config.storage).unwrap();
        snapshot_registry(&config, &storage).await.unwrap();
        snapshot_apicurio(&config, &storage).await.unwrap();
        assert!(root
            .path()
            .join("test/schema-registry/_global_config.json")
            .is_file());
        assert!(root
            .path()
            .join("test/apicurio-registry/_manifest.json")
            .is_file());

        fail.store(true, Ordering::Relaxed);
        snapshot_registry(&config, &storage).await.unwrap();
        snapshot_apicurio(&config, &storage).await.unwrap();
        config.schema_registry.as_mut().unwrap().backup =
            Some(kafka_backup_core::schema_registry::SchemaBackupOptions {
                fail_on_partial: true,
                ..Default::default()
            });
        assert!(snapshot_registry(&config, &storage).await.is_err());
        config
            .apicurio_registry
            .as_mut()
            .unwrap()
            .backup
            .as_mut()
            .unwrap()
            .fail_on_partial = true;
        assert!(snapshot_apicurio(&config, &storage).await.is_err());

        for apicurio in [false, true] {
            let stop_snapshots = CancellationToken::new();
            let stop_backup = CancellationToken::new();
            let (shutdown, _) = tokio::sync::broadcast::channel(1);
            let run = async {
                // Exercise cancellation before the engine has subscribed.
                tokio::time::sleep(Duration::from_millis(150)).await;
                let mut receiver = shutdown.subscribe();
                receiver.recv().await.unwrap();
                Ok::<_, Error>("flushed")
            };
            let backup = run_with_graceful_stop(run, &stop_backup, shutdown.clone(), "test");
            let periodic = run_periodic_snapshots(
                Duration::from_millis(10),
                &stop_snapshots,
                &stop_backup,
                || async {
                    if apicurio {
                        snapshot_apicurio(&config, &storage).await
                    } else {
                        snapshot_registry(&config, &storage).await
                    }
                },
            );
            let peer = run_periodic_snapshots(
                Duration::from_secs(60),
                &stop_snapshots,
                &stop_backup,
                || async { Ok(()) },
            );
            let (backup, periodic, peer) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(backup, periodic, peer)
            })
            .await
            .expect("fatal snapshot must stop the engine and both periodic loops");
            assert_eq!(backup.unwrap(), "flushed");
            let error = periodic.unwrap_err().to_string();
            assert!(
                error.contains(if apicurio {
                    "Apicurio Registry snapshot failed"
                } else {
                    "Schema Registry snapshot failed"
                }),
                "{error}"
            );
            peer.unwrap();
        }

        config
            .schema_registry
            .as_mut()
            .unwrap()
            .backup
            .as_mut()
            .unwrap()
            .fail_on_partial = false;
        config
            .apicurio_registry
            .as_mut()
            .unwrap()
            .backup
            .as_mut()
            .unwrap()
            .fail_on_partial = false;
        for apicurio in [false, true] {
            let stop_snapshots = CancellationToken::new();
            let stop_backup = CancellationToken::new();
            let attempts = std::sync::atomic::AtomicUsize::new(0);
            tokio::time::timeout(
                Duration::from_secs(3),
                run_periodic_snapshots(
                    Duration::from_millis(10),
                    &stop_snapshots,
                    &stop_backup,
                    || async {
                        let result = if apicurio {
                            snapshot_apicurio(&config, &storage).await
                        } else {
                            snapshot_registry(&config, &storage).await
                        };
                        if attempts.fetch_add(1, Ordering::SeqCst) == 1 {
                            stop_snapshots.cancel();
                        }
                        result
                    },
                ),
            )
            .await
            .expect("nonfatal snapshot errors must not stop periodic refreshes")
            .unwrap();
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
            assert!(!stop_backup.is_cancelled());
        }
        mock.abort();
    }

    #[tokio::test]
    async fn completed_backup_stops_periodic_snapshots_without_requesting_shutdown() {
        let stop_snapshots = CancellationToken::new();
        let stop_backup = CancellationToken::new();
        let (shutdown, mut receiver) = tokio::sync::broadcast::channel(1);
        let backup = async {
            let result = run_with_graceful_stop(
                async { Ok::<_, Error>(()) },
                &stop_backup,
                shutdown,
                "test",
            )
            .await;
            stop_snapshots.cancel();
            result
        };
        let periodic = run_periodic_snapshots(
            Duration::from_secs(60),
            &stop_snapshots,
            &stop_backup,
            || async { panic!("completed backup must not start a snapshot") },
        );
        let (backup, periodic) = tokio::join!(backup, periodic);
        backup.unwrap();
        periodic.unwrap();
        assert!(!stop_backup.is_cancelled());
        assert!(receiver.try_recv().is_err());
    }
}

async fn run_periodic_snapshots<F, S>(
    interval: Duration,
    stop_snapshots: &CancellationToken,
    stop_backup: &CancellationToken,
    mut snapshot: F,
) -> Result<()>
where
    F: FnMut() -> S,
    S: Future<Output = Result<()>>,
{
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop_snapshots.cancelled() => return Ok(()),
            _ = ticker.tick() => {
                if let Err(error) = snapshot().await {
                    stop_backup.cancel();
                    stop_snapshots.cancel();
                    return Err(error);
                }
            }
        }
    }
}

async fn run_with_graceful_stop<F: Future>(
    run: F,
    stop: &CancellationToken,
    shutdown: tokio::sync::broadcast::Sender<()>,
    name: &str,
) -> F::Output {
    tokio::pin!(run);
    tokio::select! {
        biased;
        result = &mut run => return result,
        _ = stop.cancelled() => {}
    }
    info!(%name, "Stopping the running backup engine gracefully");
    // The engine subscribes after asynchronous startup work. Retry until its
    // receiver exists so an early snapshot failure cannot lose the stop signal.
    let mut retry = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {
            biased;
            result = &mut run => return result,
            _ = retry.tick() => {
                if shutdown.send(()).is_ok() {
                    return run.await;
                }
            }
        }
    }
}

async fn run_backup_engine(
    config: Config,
    prometheus: Option<Arc<PrometheusMetrics>>,
    name: &str,
    stop: &CancellationToken,
) -> Result<MetricsReport> {
    let engine = BackupEngine::new_with_metrics(config, prometheus)
        .await
        .map_err(|e| Error::core(format!("Failed to create backup engine: {e}")))?;
    let stop_forwarder = crate::shutdown::current().map(|shutdown| {
        let stop = stop.clone();
        let name = name.to_owned();
        tokio::spawn(async move {
            shutdown.await;
            info!(%name, "Operator shutting down; stopping the running backup engine");
            stop.cancel();
        })
    });
    let result = run_with_graceful_stop(engine.run(), stop, engine.shutdown_handle(), name).await;
    if let Some(task) = stop_forwarder {
        task.abort();
    }
    result.map_err(|e| Error::core(format!("Backup execution failed: {e}")))?;
    Ok(engine.metrics().report())
}

async fn execute_backup_internal(
    backup: &KafkaBackup,
    client: &Client,
    namespace: &str,
) -> Result<BackupResult> {
    let name = backup.name_any();

    let backup_id = backup_id_for(backup, Utc::now());

    info!(
        name = %name,
        backup_id = %backup_id,
        incremental = is_incremental(backup),
        "Building backup configuration"
    );

    // 1. Build resolved configuration from CRD spec using adapters
    let resolved_config = build_backup_config(backup, client, namespace).await?;

    // 2. Ensure storage directory exists before creating the backup engine
    ensure_storage_directories(&resolved_config.storage)?;

    // 2b. Create TLS file manager if TLS is configured
    let tls_manager = if let Some(tls) = &resolved_config.kafka.tls {
        let tls_dir = default_tls_dir("KafkaBackup", namespace, &name);
        Some(TlsFileManager::new(tls, &tls_dir)?)
    } else {
        None
    };

    // 3. Convert to kafka-backup-core Config
    let core_config = to_core_backup_config(&resolved_config, &backup_id, tls_manager.as_ref())
        .map_err(|e| Error::Core(format!("Failed to build core config: {}", e)))?;
    let registry_snapshot = (registry::enabled(&core_config).is_some()
        || enabled_apicurio(&core_config).is_some())
    .then(|| {
        kafka_backup_core::storage::create_backend(&core_config.storage)
            .map(|storage| (core_config.clone(), storage))
            .map_err(|e| Error::storage(format!("Cannot open registry snapshot storage: {e}")))
    })
    .transpose()?;

    info!(
        name = %name,
        backup_id = %backup_id,
        topics = ?resolved_config.topics,
        "Starting backup engine"
    );

    // 4. Change working directory to storage path before creating engine
    // The kafka-backup-core library creates SQLite offset database using relative path
    // ./backup_id-offsets.db, so we need to ensure current directory is writable
    let working_dir = get_storage_working_directory(&resolved_config.storage);
    let original_dir = std::env::current_dir().ok();
    if let Err(e) = std::env::set_current_dir(&working_dir) {
        return Err(Error::Storage(format!(
            "Failed to change working directory to '{}': {}",
            working_dir.display(),
            e
        )));
    }
    debug!(working_dir = %working_dir.display(), "Changed working directory for backup engine");

    // 5. Create the backup engine (async constructor)
    //
    // Hand the engine the shared core metrics registry so its runtime metrics
    // (lag, throughput, storage IO, snapshot progress) land on the operator's
    // own /metrics endpoint. Omitting it leaves those families unexposed, which
    // is what made them invisible to Prometheus (issue #73).
    let core_prometheus = if core_metrics_enabled(&resolved_config) {
        Some(metrics::core_metrics())
    } else {
        debug!(name = %name, "Core runtime metrics disabled for this backup");
        None
    };

    let stop_snapshots = CancellationToken::new();
    let stop_backup = CancellationToken::new();
    let run_backup = async {
        let result = run_backup_engine(core_config, core_prometheus, &name, &stop_backup).await;
        stop_snapshots.cancel();
        result
    };
    let periodic = async {
        if let Some((config, storage)) = &registry_snapshot {
            if resolved_config.backup_options.continuous {
                let Some(registry) = registry::enabled(config) else {
                    return Ok(());
                };
                let options = registry.backup_options();
                return run_periodic_snapshots(
                    options.snapshot_interval_or_default(),
                    &stop_snapshots,
                    &stop_backup,
                    || snapshot_registry(config, storage),
                )
                .await;
            }
        }
        Ok(())
    };
    let apicurio_periodic = async {
        if let Some((config, storage)) = &registry_snapshot {
            if resolved_config.backup_options.continuous {
                let Some(apicurio) = enabled_apicurio(config) else {
                    return Ok(());
                };
                return run_periodic_snapshots(
                    apicurio.backup_options().snapshot_interval_or_default(),
                    &stop_snapshots,
                    &stop_backup,
                    || snapshot_apicurio(config, storage),
                )
                .await;
            }
        }
        Ok(())
    };
    let (run_result, periodic_result, apicurio_periodic_result) =
        tokio::join!(run_backup, periodic, apicurio_periodic);

    // Restore original working directory after backup completes
    if let Some(ref orig) = original_dir {
        let _ = std::env::set_current_dir(orig);
    }

    for error in [
        periodic_result.as_ref().err(),
        apicurio_periodic_result.as_ref().err(),
    ]
    .into_iter()
    .flatten()
    {
        warn!(%name, %error, "Fatal periodic registry snapshot failure");
    }
    let final_snapshot = registry_snapshot
        .as_ref()
        .filter(|_| periodic_result.is_ok() && apicurio_periodic_result.is_ok());
    let (registry_result, apicurio_result) = if let Some((config, storage)) = final_snapshot {
        tokio::join!(
            async {
                if registry::enabled(config).is_some() {
                    snapshot_registry(config, storage).await?;
                }
                Ok::<_, Error>(())
            },
            async {
                if enabled_apicurio(config).is_some() {
                    snapshot_apicurio(config, storage).await?;
                }
                Ok::<_, Error>(())
            }
        )
    } else {
        (Ok(()), Ok(()))
    };
    // Keep the Kafka error primary even when the final registry pass also failed.
    let metrics_report = run_result?;
    periodic_result?;
    apicurio_periodic_result?;
    registry_result?;
    apicurio_result?;

    info!(
        name = %name,
        backup_id = %backup_id,
        records = metrics_report.records_processed,
        bytes = metrics_report.bytes_written,
        "Backup completed successfully"
    );

    let mut retention_report = None;
    let mut retention_error = None;

    match retention::apply_retention(
        &name,
        backup.spec.retention.as_ref(),
        &resolved_config.storage,
        Some(&backup_id),
    )
    .await
    {
        Ok(report) => retention_report = report,
        Err(e) => {
            warn!(
                name = %name,
                backup_id = %backup_id,
                error = %e,
                "Backup completed but retention pruning failed"
            );
            retention_error = Some(e.to_string());
        }
    }

    Ok(BackupResult {
        backup_id,
        records_processed: metrics_report.records_processed,
        bytes_processed: metrics_report.bytes_written,
        segments_completed: metrics_report.segments_written,
        retention: retention_report,
        retention_error,
    })
}

/// Update status to Ready
pub async fn update_status_ready(
    backup: &KafkaBackup,
    client: &Client,
    namespace: &str,
) -> Result<()> {
    let name = backup.name_any();
    let api: Api<KafkaBackup> = Api::namespaced(client.clone(), namespace);

    // Calculate next scheduled backup
    let next_backup = backup.spec.schedule.as_ref().and_then(|s| {
        Schedule::from_str(s)
            .ok()
            .and_then(|sched| sched.upcoming(Utc).next())
    });

    let status = json!({
        "status": {
            "phase": "Ready",
            "message": "Backup schedule is active",
            "nextScheduledBackup": next_backup,
            "observedGeneration": backup.metadata.generation,
            "checkpointEnabled": backup.spec.checkpoint.as_ref().map(|c| c.enabled).unwrap_or(true),
            "resumable": is_incremental(backup),
            "conditions": [{
                "type": "Ready",
                "status": "True",
                "lastTransitionTime": Utc::now(),
                "reason": "ScheduleActive",
                "message": "Backup schedule is configured and active"
            }]
        }
    });

    api.patch_status(
        &name,
        &PatchParams::apply("kafka-backup-operator"),
        &Patch::Merge(status),
    )
    .await?;

    Ok(())
}

/// Update status to Failed
pub async fn update_status_failed(
    backup: &KafkaBackup,
    client: &Client,
    namespace: &str,
    error_message: &str,
) -> Result<()> {
    let name = backup.name_any();
    let api: Api<KafkaBackup> = Api::namespaced(client.clone(), namespace);

    let status = json!({
        "status": {
            "phase": "Failed",
            "message": error_message,
            "observedGeneration": backup.metadata.generation,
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

/// Ensure storage directories exist before backup execution
/// This prevents "unable to open database file" errors from the core library
fn ensure_storage_directories(storage: &ResolvedStorage) -> Result<()> {
    match storage {
        ResolvedStorage::Local(local) => {
            let path = Path::new(&local.path);
            if !path.exists() {
                debug!(path = %local.path, "Creating storage directory");
                std::fs::create_dir_all(path).map_err(|e| {
                    Error::Storage(format!(
                        "Failed to create storage directory '{}': {}",
                        local.path, e
                    ))
                })?;
            }
            // Also create subdirectories that kafka-backup-core expects
            let metadata_path = path.join("metadata");
            let segments_path = path.join("segments");

            if !metadata_path.exists() {
                debug!(path = ?metadata_path, "Creating metadata subdirectory");
                std::fs::create_dir_all(&metadata_path).map_err(|e| {
                    Error::Storage(format!("Failed to create metadata directory: {}", e))
                })?;
            }

            if !segments_path.exists() {
                debug!(path = ?segments_path, "Creating segments subdirectory");
                std::fs::create_dir_all(&segments_path).map_err(|e| {
                    Error::Storage(format!("Failed to create segments directory: {}", e))
                })?;
            }

            info!(path = %local.path, "Storage directories ready");
            Ok(())
        }
        // Cloud storage backends handle directory creation automatically
        ResolvedStorage::S3(_) | ResolvedStorage::Azure(_) | ResolvedStorage::Gcs(_) => Ok(()),
    }
}

/// Get the working directory path for the storage backend
/// This is used to ensure the SQLite offset database is created in a writable location
fn get_storage_working_directory(storage: &ResolvedStorage) -> std::path::PathBuf {
    match storage {
        ResolvedStorage::Local(local) => std::path::PathBuf::from(&local.path),
        // For cloud storage, use /tmp as the working directory
        ResolvedStorage::S3(_) | ResolvedStorage::Azure(_) | ResolvedStorage::Gcs(_) => {
            std::path::PathBuf::from("/tmp")
        }
    }
}

#[cfg(test)]
mod should_run_backup_tests {
    use super::*;
    use crate::crd::{KafkaBackup, KafkaBackupStatus};
    use chrono::TimeZone;
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
    use serde_json::json;

    fn make_backup(creation: DateTime<Utc>, status: Option<KafkaBackupStatus>) -> KafkaBackup {
        let spec = serde_json::from_value(json!({
            "kafkaCluster": {"bootstrapServers": ["localhost:9092"]},
            "topics": ["t"],
            "storage": {
                "storageType": "pvc",
                "pvc": {"claimName": "c"}
            },
        }))
        .unwrap();
        let mut b = KafkaBackup::new("test", spec);
        b.metadata.creation_timestamp = Some(Time(
            k8s_openapi::jiff::Timestamp::new(
                creation.timestamp(),
                creation.timestamp_subsec_nanos() as i32,
            )
            .unwrap(),
        ));
        b.status = status;
        b
    }

    fn every_ten_seconds() -> Schedule {
        // cron crate 0.12 expects 7 fields: sec min hour dom month dow year
        Schedule::from_str("*/10 * * * * * *").unwrap()
    }

    fn at(h: u32, m: u32, s: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 4, 21, h, m, s).unwrap()
    }

    #[test]
    fn future_year_schedule_starts_at_its_first_matching_date() {
        let creation = Utc.with_ymd_and_hms(2026, 11, 24, 8, 0, 0).unwrap();
        let mut backup = make_backup(creation, None);
        backup.metadata.name = Some("future-year-backup".to_string());
        let schedule = Schedule::from_str("0 0 0 * * * 2027").unwrap();
        let first_tick = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap();

        assert!(!should_run_backup(
            &backup,
            &schedule,
            first_tick - chrono::Duration::seconds(1)
        ));
        assert!(should_run_backup(&backup, &schedule, first_tick));
    }

    /// Cold start, creation timestamp well before now → a tick has elapsed
    /// between creation and now, so backup fires.
    #[test]
    fn cold_start_past_first_tick_fires() {
        let creation = at(10, 0, 0);
        let now = at(10, 0, 30);
        let backup = make_backup(creation, None);
        assert!(should_run_backup(&backup, &every_ten_seconds(), now));
    }

    /// Cold start inside the first interval (less than one cron interval has
    /// elapsed since creation) → not due yet.
    #[test]
    fn cold_start_inside_first_interval_skips() {
        let creation = at(10, 0, 1); // 1 second past the :00 tick
        let now = at(10, 0, 5); // still before the :10 tick
        let backup = make_backup(creation, None);
        assert!(!should_run_backup(&backup, &every_ten_seconds(), now));
    }

    /// A scheduled tick has passed since lastScheduleTime → fires.
    #[test]
    fn overdue_tick_fires() {
        let now = at(10, 0, 25);
        let status = KafkaBackupStatus {
            last_schedule_time: Some(at(10, 0, 14)), // next tick after is :20
            ..Default::default()
        };
        let backup = make_backup(at(9, 0, 0), Some(status));
        assert!(should_run_backup(&backup, &every_ten_seconds(), now));
    }

    /// Mid-interval between ticks → does not fire. Regression guard for the
    /// strict `>` inequality (bug 2 in issue #93).
    #[test]
    fn mid_interval_does_not_fire() {
        let now = at(10, 0, 23);
        let status = KafkaBackupStatus {
            last_schedule_time: Some(at(10, 0, 20)), // next tick after is :30, still in the future
            ..Default::default()
        };
        let backup = make_backup(at(9, 0, 0), Some(status));
        assert!(!should_run_backup(&backup, &every_ten_seconds(), now));
    }

    /// Reflector-cache race: a second reconcile fires immediately after the
    /// first one wrote `Running(lastScheduleTime=now)`; the cache has the
    /// tentative anchor but not yet the `Completed` patch. Must NOT re-fire.
    /// Regression guard for bug 1 in issue #93 (the reported symptom).
    #[test]
    fn cache_lag_after_running_patch_does_not_double_fire() {
        let now = at(10, 0, 20);
        let status = KafkaBackupStatus {
            phase: Some("Running".into()),
            last_schedule_time: Some(at(10, 0, 20)), // just written by predecessor reconcile
            last_backup_time: None,                  // Completed patch not yet absorbed
            ..Default::default()
        };
        let backup = make_backup(at(9, 0, 0), Some(status));
        assert!(!should_run_backup(&backup, &every_ten_seconds(), now));
    }

    /// `Failed` phase mid-interval: merge-patch preserved `lastScheduleTime`,
    /// so the next reconcile triggered by the Failed status patch must skip
    /// until the next scheduled tick. Regression guard for bug 3 in issue #93
    /// (the Failed→reconcile→re-execute CPU loop).
    #[test]
    fn failed_phase_mid_interval_does_not_retry_immediately() {
        let now = at(10, 0, 22);
        let status = KafkaBackupStatus {
            phase: Some("Failed".into()),
            last_schedule_time: Some(at(10, 0, 20)), // next tick after is :30
            ..Default::default()
        };
        let backup = make_backup(at(9, 0, 0), Some(status));
        assert!(!should_run_backup(&backup, &every_ten_seconds(), now));
    }

    #[test]
    fn one_shot_running_completed_and_failed_do_not_execute_again() {
        for phase in ["Running", "Completed", "Failed"] {
            let status = KafkaBackupStatus {
                phase: Some(phase.into()),
                ..Default::default()
            };
            let backup = make_backup(at(9, 0, 0), Some(status));

            assert_ne!(
                one_shot_backup_decision(&backup),
                OneShotBackup::Run,
                "one-shot backup in phase {phase} must not re-execute"
            );
        }
    }

    #[test]
    fn one_shot_without_terminal_or_running_phase_executes() {
        let backup_without_status = make_backup(at(9, 0, 0), None);
        assert_eq!(
            one_shot_backup_decision(&backup_without_status),
            OneShotBackup::Run
        );

        let pending_status = KafkaBackupStatus {
            phase: Some("Pending".into()),
            ..Default::default()
        };
        let pending_backup = make_backup(at(9, 0, 0), Some(pending_status));
        assert_eq!(
            one_shot_backup_decision(&pending_backup),
            OneShotBackup::Run
        );
    }
}

#[cfg(test)]
mod backup_id_tests {
    //! Issue #94: a scheduled backup with checkpointing enabled is documented
    //! as incremental, but the engine resumes from `{backup_id}/offsets.db`
    //! and `{backup_id}/manifest.json`, so a backup ID that changes on every
    //! run can never resume and every run is a full backup.
    use super::*;
    use crate::crd::KafkaBackup;
    use chrono::TimeZone;
    use serde_json::json;

    fn make_backup(spec_overrides: serde_json::Value) -> KafkaBackup {
        let mut spec = json!({
            "kafkaCluster": {"bootstrapServers": ["localhost:9092"]},
            "topics": ["t"],
            "storage": {
                "storageType": "pvc",
                "pvc": {"claimName": "c"}
            },
        });
        spec.as_object_mut()
            .unwrap()
            .extend(spec_overrides.as_object().unwrap().clone());
        KafkaBackup::new("orders-hourly", serde_json::from_value(spec).unwrap())
    }

    fn first_run() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 2, 4, 0, 0).unwrap()
    }

    fn second_run() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 2, 5, 0, 0).unwrap()
    }

    /// The documented incremental configuration (`checkpoint.enabled: true`
    /// with `stopAtCurrentOffsets: true` on a schedule) must address the same
    /// backup set on every run, otherwise the saved checkpoint is never found.
    #[test]
    fn incremental_scheduled_backup_reuses_resource_name_as_backup_id() {
        let backup = make_backup(json!({
            "schedule": "0 0 * * * * *",
            "stopAtCurrentOffsets": true,
            "checkpoint": {"enabled": true, "intervalSecs": 15},
        }));

        assert!(is_incremental(&backup));
        assert_eq!(backup_id_for(&backup, first_run()), "orders-hourly");
        assert_eq!(backup_id_for(&backup, second_run()), "orders-hourly");
    }

    /// `checkpoint.enabled` defaults to true, so a bare `checkpoint: {}`
    /// block is incremental as well.
    #[test]
    fn checkpoint_block_defaults_to_enabled_and_incremental() {
        let backup = make_backup(json!({
            "schedule": "0 0 * * * * *",
            "checkpoint": {},
        }));

        assert!(is_incremental(&backup));
        assert_eq!(backup_id_for(&backup, first_run()), "orders-hourly");
    }

    /// Without a checkpoint block every run is a standalone full backup and
    /// keeps its own timestamped backup set (the documented "full scheduled
    /// backup" mode, and the pre-fix behaviour).
    #[test]
    fn no_checkpoint_block_keeps_a_timestamped_backup_id_per_run() {
        let backup = make_backup(json!({
            "schedule": "0 0 * * * * *",
            "stopAtCurrentOffsets": true,
        }));

        assert!(!is_incremental(&backup));
        assert_eq!(
            backup_id_for(&backup, first_run()),
            "orders-hourly-20261102-040000"
        );
        assert_eq!(
            backup_id_for(&backup, second_run()),
            "orders-hourly-20261102-050000"
        );
    }

    #[test]
    fn checkpoint_disabled_keeps_a_timestamped_backup_id_per_run() {
        let backup = make_backup(json!({
            "schedule": "0 0 * * * * *",
            "checkpoint": {"enabled": false},
        }));

        assert!(!is_incremental(&backup));
        assert_eq!(
            backup_id_for(&backup, first_run()),
            "orders-hourly-20261102-040000"
        );
    }

    /// A continuous backup is a single long-running engine; it tracks offsets
    /// on its own and each (re)start is a new backup set, as before.
    #[test]
    fn continuous_backup_keeps_a_timestamped_backup_id_per_run() {
        let backup = make_backup(json!({
            "continuous": true,
            "checkpoint": {"enabled": true},
        }));

        assert!(!is_incremental(&backup));
        assert_eq!(
            backup_id_for(&backup, first_run()),
            "orders-hourly-20261102-040000"
        );
    }

    /// The rule does not depend on a schedule: a one-shot backup with
    /// checkpointing resumes its backup set if it is re-created (core's
    /// "incremental one-shot" mode).
    #[test]
    fn one_shot_backup_with_checkpoint_is_incremental() {
        let backup = make_backup(json!({
            "checkpoint": {"enabled": true},
        }));

        assert!(is_incremental(&backup));
        assert_eq!(backup_id_for(&backup, first_run()), "orders-hourly");
    }

    /// The generated suffix must stay in the exact form retention recognises
    /// as operator-owned (`is_generated_backup_suffix`), or full-mode sets
    /// would stop being pruned.
    #[test]
    fn timestamped_backup_id_is_recognised_by_retention() {
        let backup = make_backup(json!({"schedule": "0 0 * * * * *"}));
        let id = backup_id_for(&backup, first_run());
        assert!(retention::is_owned_backup_id("orders-hourly", &id), "{id}");
        assert!(retention::is_owned_backup_id(
            "orders-hourly",
            "orders-hourly"
        ));
    }
}

#[cfg(test)]
mod gcs_auth_tests {
    use super::validate_storage;
    use crate::crd::StorageSpec;
    use serde_json::json;

    fn storage(gcs: serde_json::Value) -> StorageSpec {
        serde_json::from_value(json!({
            "storageType": "gcs",
            "gcs": gcs,
        }))
        .unwrap()
    }

    #[test]
    fn workload_identity_does_not_require_a_secret() {
        let storage = storage(json!({
            "bucket": "backups",
            "useWorkloadIdentity": true,
        }));
        assert!(validate_storage(&storage).is_ok());
    }

    #[test]
    fn secret_without_workload_identity_stays_valid() {
        let storage = storage(json!({
            "bucket": "backups",
            "credentialsSecret": {"name": "gcp-key"},
        }));
        assert!(validate_storage(&storage).is_ok());
    }

    #[test]
    fn missing_secret_and_workload_identity_is_rejected() {
        let storage = storage(json!({"bucket": "backups"}));
        let err = validate_storage(&storage).unwrap_err().to_string();
        assert!(err.contains("credentialsSecret"), "unexpected error: {err}");
    }

    #[test]
    fn secret_and_workload_identity_together_are_rejected() {
        let storage = storage(json!({
            "bucket": "backups",
            "useWorkloadIdentity": true,
            "credentialsSecret": {"name": "gcp-key"},
        }));
        let err = validate_storage(&storage).unwrap_err().to_string();
        assert!(
            err.contains("mutually exclusive"),
            "unexpected error: {err}"
        );
    }
}
