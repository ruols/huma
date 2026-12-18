//! In-process Pure-Rust Huma v2 Engine (`huma-core` + `huma-storage` + `huma-adapters`).
//!
//! Eliminates all external Bun/`huma` CLI and `git` subprocess calls by invoking the workspace
//! crates directly inside the single Huma Desktop process.

use crate::config::{
    compatible_same_harnesses, get_harness_auto_mirror_mode, list_auto_mirror_harness_modes,
    load_config, now_iso_string, read_json_object, requires_native_binary_mirror,
    resolve_harness_auto_mirror_mode, supports_cross_agent_mirror, supports_native_auto_mirror,
    update_config, write_json_atomic, VALID_HARNESSES,
};
use crate::error::{IpcError, IpcResult};
use crate::paths::{expand_tilde, HumaPaths};
use crate::types::{
    ActivityHeatmapDay, ActivityHeatmapReport, AutoMirrorMode, AutoMirrorProgressEvent,
    AutoMirrorRunReport, CheckpointRef, ClearAutoMirrorReport, CommitFileStat,
    ConfigPatch, DeleteBranchResponse, DetectHarnessesResponse, DlpAuditEventItem,
    ExportGitLayoutResult, GitCommitDetailResponse, GitLogEntry, GitLogResponse, GitRefsResponse,
    HarnessDetectionItem, HydrateHeadResult, InitHumaResponse, ListSessionsResponse,
    LocalBranchRef, LocalCoalesceResult, ProjectSummary, SearchSessionHit, SearchSessionsResult,
    SearchTurnHit, SessionArtifactEntry, SessionDetailResponse, SessionHeadSummary,
    SetupAntigravityResponse, StatusResponse, SynthesizeHeadsResult, V1MigrationReport,
    V1MigrationStatus,
};
use chrono::{DateTime, Duration as ChronoDuration, Local, NaiveDate, SecondsFormat, TimeZone, Utc};
use futures_util::FutureExt;
use huma_adapters::{
    exported_session_to_ingest_request, extract_session_metadata,
    hydrated_head_data_to_snapshot_with_options, resolve_antigravity_project_name_map, AdapterEnv,
    AdapterRegistry, ExportOptions, HydrateBridgeOptions, IngestBridgeOptions, ListFilter,
    LiveSessionSummary, RestoreMode, RestoreOptions,
};
use huma_core::cas::LocalCasStore;
use huma_core::db::{SessionListFilter, V2Database};
use huma_core::dlp::DefaultDlpScanner;
use huma_core::export::{export_to_git_layout, ExportGitOptions};
use huma_core::fingerprint::{
    resolve_harness_logical_project_identity, resolve_project_identity_with_options,
    ProjectIdentity, ResolveProjectOptions,
};
use huma_core::hlc::{Hlc, HlcClock};
use huma_core::ids::{
    derive_fork_conversation_uuid, sanitize_device_id, ContentHash, HarnessId, HeadId, ProjectId,
    SessionId,
};
use huma_core::ingest::{
    create_explicit_fork, hydrate_head_snapshot_with_options, ingest_exported_session,
    resolve_restore_target_conversation_id, synthesize_heads as core_synthesize_heads,
    ExplicitForkRequest, HydrateOptions, SynthesizeRequest,
};
use huma_core::migrate::{migrate_v1_repo, MigrationOptions, MigrationReport};
use huma_core::model::{
    ArtifactKind, DlpActionTaken, DlpAuditEvent, DlpStatus, DlpTargetKind, ForkReason, HeadStatus,
    HwalEvent, HwalEventPayload, LocalHeadBinding, Project, Session, SessionHead, SnapshotKind,
    SnapshotObject, TurnObject, TurnRole,
};
use huma_core::tcc::is_macos_tcc_protected_path_for;
use huma_core::traits::{DlpBinaryAction, DlpPolicy};
use huma_core::wal::hwal_event_to_outbox_record;
use huma_core::{AutoMirrorCandidate, AutoMirrorRecord};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;
use uuid::Uuid;

/// Maximum number of unmirrored heads processed per enabled `autoMirror` harness in a single pass.
pub const DEFAULT_AUTO_MIRROR_PER_CYCLE: usize = 25;

/// Parameters for in-process live session ingestion (`snapshot_now` & `SyncService`).
#[derive(Debug, Clone, Default)]
pub struct IngestSessionsParams {
    pub message: Option<String>,
    pub all: bool,
    pub project_fingerprint: Option<String>,
    pub session_slug: Option<String>,
    pub harness: Option<String>,
    pub include_full_transcript: bool,
    pub include_native_mirror: bool,
    pub snapshot_kind: Option<SnapshotKind>,
    pub checkpoint_name: Option<String>,
    pub force: bool,
}

/// Summary returned by an in-process ingestion pass.
#[derive(Debug, Clone, Default)]
pub struct IngestBatchSummary {
    pub created: usize,
    pub updated: usize,
    pub unchanged: usize,
    pub failed: usize,
    pub total_turns_added: usize,
    pub total_artifacts_written: usize,
    pub artifacts_skipped: usize,
    pub dlp_findings_count: usize,
    pub latest_snapshot_hash: Option<String>,
    pub latest_session_slug: Option<String>,
}

/// Live incremental progress callback invoked during [`V2Engine::run_auto_mirror_pass_with_progress`]
/// with structured [`AutoMirrorProgressEvent`] updates (`active: true` at start and after each
/// candidate, followed by a guaranteed `active: false` on pass completion).
pub type AutoMirrorProgressCallback = Arc<dyn Fn(AutoMirrorProgressEvent) + Send + Sync>;

type HeatmapCacheKey = (Option<String>, usize, String);

/// Thread-safe in-process Huma v2 Engine shared via Tauri `AppState`.
pub struct V2Engine {
    paths: HumaPaths,
    env_override: Option<AdapterEnv>,
    db_slot: Mutex<Option<Arc<V2Database>>>,
    cas_slot: Mutex<Option<Arc<LocalCasStore>>>,
    clock_slot: Mutex<Option<Arc<HlcClock>>>,
    heatmap_cache: Mutex<HashMap<HeatmapCacheKey, (u64, ActivityHeatmapReport)>>,
    dlp_scanner: Arc<DefaultDlpScanner>,
    /// Coordinates concurrent CAS writers (shared `read` lock) with exclusive local maintenance
    /// (`write` lock in `compact_local_storage` & boot auto-heal) so orphan pruning never races
    /// with active session ingestion/forking/checkpointing.
    maintenance_lock: RwLock<()>,
    /// Per-harness locks serializing concurrent auto-mirror passes for the SAME target harness
    /// so two triggers (e.g. toggling `autoMirror` ON while a background pull finishes) never
    /// write the same native agent file simultaneously, while fast text-native harnesses
    /// (`claude-code`, `codex`, `pi`, etc.) are NEVER blocked by slow binary hydration on
    /// `antigravity` / `agy-cli`.
    auto_mirror_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Serializes local `reconcile_antigravity_mirrors` runs across concurrent callers.
    antigravity_reconcile_lock: Mutex<()>,
    /// Set when an Antigravity session was mirrored (or reconciled) while `language_server` was
    /// running so the LS-exit watcher restores `agyhub_summaries_proto.pb` immediately once LS exits.
    antigravity_proto_reconcile_pending: AtomicBool,
    /// Lightweight hint set when Antigravity auto-mirror is enabled/executed so `SyncService`
    /// begins watching `language_server` immediately on the next 2s tick.
    antigravity_watch_hint: AtomicBool,
    min_orphan_age_secs: u64,
}

impl V2Engine {
    pub fn new(paths: HumaPaths) -> Self {
        Self {
            paths,
            env_override: None,
            db_slot: Mutex::new(None),
            cas_slot: Mutex::new(None),
            clock_slot: Mutex::new(None),
            heatmap_cache: Mutex::new(HashMap::new()),
            dlp_scanner: Arc::new(DefaultDlpScanner::new()),
            maintenance_lock: RwLock::new(()),
            auto_mirror_locks: Mutex::new(HashMap::new()),
            antigravity_reconcile_lock: Mutex::new(()),
            antigravity_proto_reconcile_pending: AtomicBool::new(false),
            antigravity_watch_hint: AtomicBool::new(false),
            min_orphan_age_secs: huma_core::DEFAULT_MIN_ORPHAN_AGE_SECS,
        }
    }

    pub fn with_adapter_env(paths: HumaPaths, env: AdapterEnv) -> Self {
        Self {
            paths,
            env_override: Some(env),
            db_slot: Mutex::new(None),
            cas_slot: Mutex::new(None),
            clock_slot: Mutex::new(None),
            heatmap_cache: Mutex::new(HashMap::new()),
            dlp_scanner: Arc::new(DefaultDlpScanner::new()),
            maintenance_lock: RwLock::new(()),
            auto_mirror_locks: Mutex::new(HashMap::new()),
            antigravity_reconcile_lock: Mutex::new(()),
            antigravity_proto_reconcile_pending: AtomicBool::new(false),
            antigravity_watch_hint: AtomicBool::new(false),
            min_orphan_age_secs: huma_core::DEFAULT_MIN_ORPHAN_AGE_SECS,
        }
    }

    fn auto_mirror_lock_for_harness(&self, harness: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self
            .auto_mirror_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            guard
                .entry(harness.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Signals `SyncService` that Antigravity auto-mirror activity occurred so its lightweight
    /// LS-exit watcher activates immediately on the next 2-second tick.
    pub fn notify_antigravity_watch_needed(&self) {
        self.antigravity_watch_hint
            .store(true, AtomicOrdering::SeqCst);
    }

    pub(crate) fn take_antigravity_watch_hint(&self) -> bool {
        self.antigravity_watch_hint
            .swap(false, AtomicOrdering::SeqCst)
    }

    pub fn is_antigravity_proto_reconcile_pending(&self) -> bool {
        self.antigravity_proto_reconcile_pending
            .load(AtomicOrdering::SeqCst)
    }

    pub fn mark_antigravity_proto_reconcile_pending(&self) {
        self.antigravity_proto_reconcile_pending
            .store(true, AtomicOrdering::SeqCst);
    }

    /// Returns `true` if Antigravity has at least one mirrored conversation recorded in SQLite.
    pub fn has_antigravity_mirrored_records(&self) -> bool {
        if !self.paths.is_initialized() {
            return false;
        }
        self.open_store()
            .ok()
            .and_then(|(db, _, _)| {
                db.list_auto_mirror_target_conversation_ids("antigravity")
                    .ok()
            })
            .is_some_and(|ids| !ids.is_empty())
    }

    /// Returns `true` if Antigravity is detected on disk or recorded as detected in `config.json`.
    pub(crate) fn is_antigravity_present_locally(&self) -> bool {
        let config_detected = self
            .paths
            .config_path
            .is_file()
            .then(|| read_json_object(&self.paths.config_path).ok())
            .flatten()
            .and_then(|root| {
                root.get("harnesses")
                    .and_then(|h| h.get("antigravity"))
                    .and_then(|e| e.get("detected"))
                    .and_then(Value::as_bool)
            })
            .unwrap_or(false);
        if config_detected {
            return true;
        }
        let env = self.adapter_env();
        env.home_dir.join(".gemini").join("antigravity").exists()
            || env
                .home_dir
                .join(".gemini")
                .join("antigravity-insiders")
                .exists()
    }

    /// Returns `true` if `antigravity` has mirrored records in SQLite, pending proto
    /// reconciliation, OR active auto-mirroring while Antigravity is actually present locally.
    pub fn has_antigravity_auto_mirror_or_records(&self) -> bool {
        if self.has_antigravity_mirrored_records() || self.is_antigravity_proto_reconcile_pending()
        {
            return true;
        }
        get_harness_auto_mirror_mode(&self.paths, "antigravity").is_enabled()
            && self.is_antigravity_present_locally()
    }

    /// Returns `true` when an Antigravity Desktop `language_server` process is currently running.
    /// In isolated test homes (`AdapterEnv::with_home`), returns `false` unless overridden via
    /// `set_antigravity_ls_running_hook` so host processes never interfere with unit tests.
    pub fn is_antigravity_language_server_running(&self) -> bool {
        if self.env_override.as_ref().is_some_and(|e| e.is_isolated_home) {
            return false;
        }
        huma_adapters::is_antigravity_language_server_running()
    }

    pub fn paths(&self) -> &HumaPaths {
        &self.paths
    }

    pub fn adapter_env(&self) -> AdapterEnv {
        self.env_override
            .clone()
            .unwrap_or_else(AdapterEnv::current)
    }

    pub fn adapter_registry(&self) -> AdapterRegistry {
        AdapterRegistry::with_all_defaults(self.adapter_env())
    }

    pub fn dlp_scanner(&self) -> &Arc<DefaultDlpScanner> {
        &self.dlp_scanner
    }

    pub fn resolve_device_id(&self) -> String {
        if self.paths.config_path.is_file() {
            if let Ok(root) = read_json_object(&self.paths.config_path) {
                if let Some(id) = root
                    .get("deviceId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return sanitize_device_id(id);
                }
            }
        }
        default_device_id()
    }

    pub fn resolve_device_name(&self) -> String {
        if self.paths.config_path.is_file() {
            if let Ok(root) = read_json_object(&self.paths.config_path) {
                if let Some(name) = root
                    .get("deviceName")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return name.to_string();
                }
            }
        }
        default_device_name()
    }

    /// Resolves the active DLP policy from `config.json`, defaulting to
    /// [`DlpPolicy::personal_e2ee_default`] for personal serverless (Mode A) vaults so opaque
    /// native binary mirrors (`.db`/`.pb`) are preserved (`AllowWithWarning`) while text-level
    /// secret redaction remains active. Explicit user overrides (`dlpPolicy`) are honored.
    pub fn resolve_dlp_policy(&self) -> DlpPolicy {
        if self.paths.config_path.is_file() {
            if let Ok(root) = read_json_object(&self.paths.config_path) {
                if let Some(val) = root.get("dlpPolicy") {
                    if let Ok(policy) = serde_json::from_value::<DlpPolicy>(val.clone()) {
                        return policy;
                    }
                    if let Some(obj) = val.as_object() {
                        let mut policy = DlpPolicy::personal_e2ee_default();
                        if let Some(enabled) = obj.get("enabled").and_then(Value::as_bool) {
                            policy.enabled = enabled;
                        }
                        if let Some(block) = obj.get("blockOnTextMatch").and_then(Value::as_bool) {
                            policy.block_on_text_match = block;
                        }
                        if let Some(action_str) = obj.get("binaryAction").and_then(Value::as_str) {
                            match action_str.trim().to_ascii_lowercase().as_str() {
                                "strip" | "strip_mirror" | "stripmirror" => {
                                    policy.binary_action = DlpBinaryAction::StripMirror;
                                }
                                "block" | "block_session" | "blocksession" => {
                                    policy.binary_action = DlpBinaryAction::BlockSession;
                                }
                                "allow" | "allow_with_warning" | "allowwithwarning" => {
                                    policy.binary_action = DlpBinaryAction::AllowWithWarning;
                                }
                                _ => {}
                            }
                        }
                        return policy;
                    }
                }
            }
        }
        DlpPolicy::personal_e2ee_default()
    }

    /// Opens (and caches) `V2Database`, `LocalCasStore`, and `HlcClock` under `~/.huma/v2/`.
    /// Requires Huma to be initialized unless `create_if_missing == true`.
    pub fn open_store_inner(
        &self,
        create_if_missing: bool,
    ) -> IpcResult<(Arc<V2Database>, Arc<LocalCasStore>, Arc<HlcClock>)> {
        if !create_if_missing && !self.paths.is_initialized() {
            return Err(IpcError::not_initialized(
                &self.paths.home.to_string_lossy(),
            ));
        }

        let mut reopened_db = false;
        let db = {
            let mut guard = self
                .db_slot
                .lock()
                .map_err(|_| IpcError::internal("V2Database mutex poisoned"))?;
            if let Some(existing) = guard.as_ref() {
                // Re-open if underlying db file was deleted (e.g., reset/tests)
                if self.paths.v2_db_path.is_file() {
                    Arc::clone(existing)
                } else {
                    let reopened = Arc::new(
                        V2Database::open(&self.paths.v2_db_path).map_err(map_core_err)?,
                    );
                    *guard = Some(Arc::clone(&reopened));
                    reopened_db = true;
                    reopened
                }
            } else {
                fs::create_dir_all(&self.paths.v2_home).map_err(|e| {
                    IpcError::io(
                        format!(
                            "Failed to create v2 store directory {}",
                            self.paths.v2_home.display()
                        ),
                        e,
                    )
                })?;
                let opened = Arc::new(
                    V2Database::open(&self.paths.v2_db_path).map_err(map_core_err)?,
                );
                *guard = Some(Arc::clone(&opened));
                opened
            }
        };
        if reopened_db {
            if let Ok(mut cache) = self.heatmap_cache.lock() {
                cache.clear();
            }
        }

        let cas = {
            let mut guard = self
                .cas_slot
                .lock()
                .map_err(|_| IpcError::internal("LocalCasStore mutex poisoned"))?;
            if let Some(existing) = guard.as_ref() {
                if self.paths.v2_home.join("objects").is_dir() {
                    Arc::clone(existing)
                } else {
                    let reopened =
                        Arc::new(LocalCasStore::open(&self.paths.v2_home).map_err(map_core_err)?);
                    *guard = Some(Arc::clone(&reopened));
                    reopened
                }
            } else {
                let opened =
                    Arc::new(LocalCasStore::open(&self.paths.v2_home).map_err(map_core_err)?);
                *guard = Some(Arc::clone(&opened));
                opened
            }
        };

        let clock = {
            let mut guard = self
                .clock_slot
                .lock()
                .map_err(|_| IpcError::internal("HlcClock mutex poisoned"))?;
            if let Some(existing) = guard.as_ref() {
                Arc::clone(existing)
            } else {
                let device_id = self.resolve_device_id();
                let created = Arc::new(HlcClock::for_device(&device_id));
                *guard = Some(Arc::clone(&created));
                created
            }
        };

        Ok((db, cas, clock))
    }

    pub fn open_store(&self) -> IpcResult<(Arc<V2Database>, Arc<LocalCasStore>, Arc<HlcClock>)> {
        self.open_store_inner(false)
    }

    /// Fast read-only SQLite aggregation on `read_conn` returning `(remote_sessions_count, remote_devices_count)`:
    /// - `remote_sessions_count`: sessions whose non-empty `origin_device_id != local_device_id`
    /// - `remote_devices_count`: distinct non-empty remote `origin_device_id` values in `sessions`
    pub fn count_remote_sessions(&self) -> IpcResult<(usize, usize)> {
        let local_device_id = self.resolve_device_id();
        let (db, _, _) = self.open_store()?;
        let (sessions_cnt, devices_cnt) = db
            .with_read_connection(|conn| {
                let row: (i64, i64) = conn.query_row(
                    "SELECT COUNT(*), COUNT(DISTINCT origin_device_id)
                     FROM sessions
                     WHERE TRIM(origin_device_id) != '' AND origin_device_id != ?1",
                    rusqlite::params![local_device_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                Ok((row.0.max(0) as usize, row.1.max(0) as usize))
            })
            .map_err(map_core_err)?;
        Ok((sessions_cnt, devices_cnt))
    }

    /// Initializes `~/.huma/v2/index.db`, `LocalCasStore`, and `~/.huma/config.json` in pure Rust.
    pub async fn init_huma(
        &self,
        default_branch: Option<&str>,
        device_id: Option<&str>,
        device_name: Option<&str>,
    ) -> IpcResult<InitHumaResponse> {
        let already_initialized = self.paths.is_initialized();

        fs::create_dir_all(&self.paths.home).map_err(|e| {
            IpcError::io(
                format!("Failed to create Huma home {}", self.paths.home.display()),
                e,
            )
        })?;
        fs::create_dir_all(&self.paths.v2_home).map_err(|e| {
            IpcError::io(
                format!(
                    "Failed to create Huma v2 directory {}",
                    self.paths.v2_home.display()
                ),
                e,
            )
        })?;

        let (db, _cas, _clock) = self.open_store_inner(true)?;

        // Detect available harnesses in pure Rust via AdapterRegistry
        let env = self.adapter_env();
        let registry = AdapterRegistry::with_all_defaults(env.clone());
        let detections = registry.detect_all(&env).await;

        let now = now_iso_string();
        let mut root = if self.paths.config_path.is_file() {
            read_json_object(&self.paths.config_path).unwrap_or_default()
        } else {
            Map::new()
        };

        root.entry("schemaVersion".to_string())
            .or_insert_with(|| json!(2));

        if let Some(id) = device_id.map(str::trim).filter(|s| !s.is_empty()) {
            let clean = sanitize_device_id(id);
            root.insert("deviceId".to_string(), Value::String(clean));
        } else if root
            .get("deviceId")
            .and_then(Value::as_str)
            .is_none_or(|s| s.trim().is_empty())
        {
            root.insert("deviceId".to_string(), Value::String(default_device_id()));
        }

        if let Some(name) = device_name.map(str::trim).filter(|s| !s.is_empty()) {
            root.insert("deviceName".to_string(), Value::String(name.to_string()));
        } else if root
            .get("deviceName")
            .and_then(Value::as_str)
            .is_none_or(|s| s.trim().is_empty())
        {
            root.insert(
                "deviceName".to_string(),
                Value::String(default_device_name()),
            );
        }

        if let Some(branch) = default_branch.map(str::trim).filter(|s| !s.is_empty()) {
            root.insert(
                "defaultBranch".to_string(),
                Value::String(branch.to_string()),
            );
        } else {
            root.entry("defaultBranch".to_string())
                .or_insert_with(|| json!("main"));
        }

        root.entry("autoSync".to_string())
            .or_insert_with(|| json!(true));
        root.entry("defaultRemote".to_string())
            .or_insert(Value::Null);
        root.entry("remotes".to_string())
            .or_insert_with(|| json!({}));
        root.entry("idleSeconds".to_string())
            .or_insert_with(|| json!(180));
        root.entry("intervalSeconds".to_string())
            .or_insert_with(|| json!(300));
        root.entry("resourceProfile".to_string())
            .or_insert_with(|| json!("balanced"));
        root.entry("createdAt".to_string())
            .or_insert_with(|| Value::String(now.clone()));

        let mut harnesses_map = root
            .get("harnesses")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        for det in &detections {
            let key = det.harness.as_str().to_string();
            if det.detected || harnesses_map.contains_key(&key) {
                let mut entry = harnesses_map
                    .get(&key)
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                let existing_enabled = entry
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                entry.insert("detected".to_string(), Value::Bool(det.detected));
                entry.insert("enabled".to_string(), Value::Bool(existing_enabled));
                entry.insert(
                    "dataDir".to_string(),
                    det.data_dir
                        .as_ref()
                        .map(|p| Value::String(p.to_string_lossy().into_owned()))
                        .unwrap_or(Value::Null),
                );
                entry.insert("detectedAt".to_string(), Value::String(now.clone()));
                harnesses_map.insert(key, Value::Object(entry));
            }
        }
        root.insert("harnesses".to_string(), Value::Object(harnesses_map));
        root.insert("updatedAt".to_string(), Value::String(now));

        write_json_atomic(&self.paths.config_path, &Value::Object(root), 0o644)?;

        // Refresh HLC clock with finalized deviceId
        if let Ok(mut guard) = self.clock_slot.lock() {
            let dev_id = self.resolve_device_id();
            *guard = Some(Arc::new(HlcClock::for_device(&dev_id)));
        }

        let head_commit = latest_snapshot_hash(&db);
        let config = load_config(&self.paths)?;

        Ok(InitHumaResponse {
            already_initialized,
            config,
            head_commit,
        })
    }

    /// Detects all 34 session-backed harnesses directly via `AdapterRegistry::with_all_defaults`, merging user
    /// `enabled` & `autoMirror` overrides from `config.json` plus mirrored session counts from SQLite.
    pub async fn detect_harnesses(&self) -> DetectHarnessesResponse {
        let env = self.adapter_env();
        let registry = AdapterRegistry::with_all_defaults(env.clone());
        let detections = registry.detect_all(&env).await;

        let config_harnesses: Map<String, Value> = self
            .paths
            .config_path
            .is_file()
            .then(|| read_json_object(&self.paths.config_path).ok())
            .flatten()
            .and_then(|root| root.get("harnesses").and_then(Value::as_object).cloned())
            .unwrap_or_default();

        let mirrored_counts: HashMap<String, usize> = self
            .open_store()
            .ok()
            .and_then(|(db, _, _)| db.count_auto_mirrored_by_harness().ok())
            .unwrap_or_default();

        let pending_ag_restart = self.is_antigravity_proto_reconcile_pending();

        let items = detections
            .into_iter()
            .map(|det| {
                let id = det.harness.as_str().to_string();
                let entry = config_harnesses.get(&id);
                let enabled = entry
                    .and_then(|v| v.get("enabled"))
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let auto_mirror_mode = resolve_harness_auto_mirror_mode(&id, entry);
                let auto_mirror = auto_mirror_mode.is_enabled();
                let supports_cross_agent = supports_cross_agent_mirror(&id);
                let supports_native = supports_native_auto_mirror(&id);
                let pending_antigravity_restart = id == "antigravity" && pending_ag_restart;
                let mirrored_sessions_count = mirrored_counts.get(&id).copied().unwrap_or(0);
                HarnessDetectionItem {
                    harness: id,
                    display_name: det.display_name,
                    detected: det.detected,
                    enabled,
                    data_dir: det.data_dir.map(|p| p.to_string_lossy().into_owned()),
                    auto_mirror,
                    auto_mirror_mode,
                    supports_cross_agent_mirror: supports_cross_agent,
                    supports_native_auto_mirror: supports_native,
                    pending_antigravity_restart,
                    mirrored_sessions_count,
                }
            })
            .collect();

        DetectHarnessesResponse { harnesses: items }
    }

    /// Returns `true` when at least one enabled harness has `autoMirrorMode != Off`.
    pub fn has_auto_mirror_enabled_harnesses(&self) -> bool {
        !list_auto_mirror_harness_modes(&self.paths).is_empty()
    }

    /// Returns `true` when at least one enabled harness explicitly opted into
    /// [`AutoMirrorMode::CrossAgent`] (meaning newly ingested local sessions may need
    /// cross-agent mirroring).
    pub fn has_cross_agent_auto_mirror_enabled(&self) -> bool {
        list_auto_mirror_harness_modes(&self.paths)
            .iter()
            .any(|(slug, mode)| {
                *mode == AutoMirrorMode::CrossAgent && supports_cross_agent_mirror(slug)
            })
    }

    /// Returns the set of harnesses NOT explicitly disabled (`enabled: false`) in `config.json`.
    pub fn enabled_harness_set(&self) -> HashSet<HarnessId> {
        let config_harnesses: Map<String, Value> = self
            .paths
            .config_path
            .is_file()
            .then(|| read_json_object(&self.paths.config_path).ok())
            .flatten()
            .and_then(|root| root.get("harnesses").and_then(Value::as_object).cloned())
            .unwrap_or_default();

        let mut enabled_set = HashSet::new();
        for id in self.adapter_registry().ids() {
            let enabled = config_harnesses
                .get(id.as_str())
                .and_then(|v| v.get("enabled"))
                .and_then(Value::as_bool)
                .unwrap_or(true);
            if enabled {
                enabled_set.insert(id);
            }
        }
        enabled_set
    }

    /// Lists live sessions from enabled adapters concurrently in pure Rust via `JoinSet`.
    pub async fn list_live_sessions(
        &self,
        harness_filter: Option<HarnessId>,
        include_subagents: bool,
    ) -> Vec<LiveSessionSummary> {
        let env = self.adapter_env();
        let registry = AdapterRegistry::with_all_defaults(env.clone());
        let enabled = if harness_filter.is_none() {
            Some(self.enabled_harness_set())
        } else {
            None
        };

        let filter = Arc::new(ListFilter {
            env: Some(env),
            project_path: None,
            include_subagents,
            limit: None,
            modified_after_ms: None,
        });

        let mut join_set = tokio::task::JoinSet::new();
        for adapter in registry.list() {
            let hid = adapter.id();
            if let Some(want) = harness_filter {
                if hid != want {
                    continue;
                }
            } else if let Some(ref enabled_set) = enabled {
                if !enabled_set.contains(&hid) {
                    continue;
                }
            }
            let filter_ref = Arc::clone(&filter);
            join_set.spawn(async move { adapter.list_sessions(&filter_ref).await });
        }

        let mut all_live = Vec::new();
        while let Some(joined) = join_set.join_next().await {
            if let Ok(Ok(mut items)) = joined {
                all_live.append(&mut items);
            }
        }

        all_live.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.harness.as_str().cmp(b.harness.as_str()))
                .then_with(|| a.conversation_id.cmp(&b.conversation_id))
        });
        all_live
    }

    /// Returns fast pure-Rust repository status directly from SQLite `index.db` (plus optional live scan).
    pub async fn get_status(&self, include_live: bool) -> IpcResult<StatusResponse> {
        let (db, _cas, _clock) = self.open_store()?;
        let paths = self.paths.clone();

        let (
            device_id,
            default_branch,
            harnesses,
            head_commit,
            head_short_sha,
            total_projects,
            total_sessions,
            pending_count,
        ) = tokio::task::spawn_blocking(move || -> IpcResult<_> {
            let config = read_json_object(&paths.config_path)?;
            let device_id = config
                .get("deviceId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(sanitize_device_id)
                .unwrap_or_else(default_device_id);
            let default_branch = config
                .get("defaultBranch")
                .and_then(Value::as_str)
                .unwrap_or("main")
                .to_string();
            let default_remote = config
                .get("defaultRemote")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let harnesses = config
                .get("harnesses")
                .cloned()
                .unwrap_or_else(|| json!({}));

            let total_projects: u64 = db
                .with_read_connection(|conn| {
                    let count: i64 =
                        conn.query_row("SELECT COUNT(*) FROM projects", [], |r| r.get(0))?;
                    Ok(count.max(0) as u64)
                })
                .map_err(map_core_err)?;
            let total_sessions = db.count_sessions(None).map_err(map_core_err)?;
            let head_commit = latest_snapshot_hash(&db);
            let head_short_sha = head_commit
                .as_deref()
                .map(|sha| sha.chars().take(7).collect::<String>());

            let pending_count = match default_remote.as_deref() {
                Some(remote) => db
                    .count_pending_outbox(remote)
                    .map(|(events, _sessions)| events)
                    .unwrap_or(0),
                None => db
                    .with_read_connection(|conn| {
                        let count: i64 = conn.query_row(
                            "SELECT COUNT(*) FROM outbox_events",
                            [],
                            |r| r.get(0),
                        )?;
                        Ok(count.max(0) as u64)
                    })
                    .unwrap_or(0),
            };

            Ok((
                device_id,
                default_branch,
                harnesses,
                head_commit,
                head_short_sha,
                total_projects,
                total_sessions,
                pending_count,
            ))
        })
        .await
        .map_err(|e| IpcError::internal(format!("get_status task failed: {e}")))??;

        let live_sessions_count = if include_live {
            self.list_live_sessions(None, false).await.len() as u64
        } else {
            0
        };

        Ok(StatusResponse {
            huma_home: self.paths.home.to_string_lossy().into_owned(),
            device_id,
            branch: Some(default_branch),
            head_commit,
            head_short_sha,
            is_clean: pending_count == 0,
            total_projects,
            total_sessions,
            pending_files_count: pending_count,
            detected_harnesses: harnesses,
            live_sessions_count,
        })
    }

    /// Lists projects directly from SQLite `V2Database` enriched with local device paths.
    pub fn list_projects_sync(&self) -> IpcResult<Vec<ProjectSummary>> {
        let (db, _cas, _clock) = self.open_store()?;
        let projects = db.list_projects(None).map_err(map_core_err)?;
        let counts_by_project = db.count_sessions_by_project().map_err(map_core_err)?;
        let device_paths = read_device_paths_map(&self.paths);

        let mut out = Vec::with_capacity(projects.len());
        for project in projects {
            let pid = project.project_id.as_str().to_string();
            let session_count = counts_by_project.get(&pid).copied().unwrap_or(0) as usize;
            let local_paths = device_paths.get(&pid).cloned().unwrap_or_default();
            out.push(ProjectSummary {
                meta: project_to_legacy_meta(&project),
                session_count,
                local_paths,
            });
        }
        out.sort_by(|a, b| {
            let fa = a
                .meta
                .get("fingerprint")
                .and_then(Value::as_str)
                .unwrap_or("");
            let fb = b
                .meta
                .get("fingerprint")
                .and_then(Value::as_str)
                .unwrap_or("");
            fa.cmp(fb)
        });
        Ok(out)
    }

    /// Lists all tracked v2 sessions (with multi-head `heads`, `dlpRedactionsCount`,
    /// `hasUnhydratedMirror`) and optional live harness sessions overlay.
    pub async fn list_sessions(
        &self,
        project_fingerprint: Option<&str>,
        harness: Option<&str>,
        include_live: bool,
        include_subagents: bool,
    ) -> IpcResult<ListSessionsResponse> {
        let (db, _cas, _clock) = self.open_store()?;

        let project_filter = match project_fingerprint.map(str::trim).filter(|s| !s.is_empty()) {
            Some(fp) => Some(
                ProjectId::new(fp)
                    .map_err(|e| IpcError::invalid_input(format!("Invalid projectFingerprint: {e}")))?,
            ),
            None => None,
        };
        let harness_filter = match harness.map(str::trim).filter(|s| !s.is_empty()) {
            Some(h) => Some(
                HarnessId::from_str(h)
                    .map_err(|e| IpcError::invalid_input(format!("Invalid harness: {e}")))?,
            ),
            None => None,
        };

        let db_for_list = Arc::clone(&db);
        let paths_for_list = self.paths.clone();
        let project_filter_for_list = project_filter.clone();
        let (projects, sessions, heads_by_session, mut session_slug_by_id) =
            tokio::task::spawn_blocking(move || -> IpcResult<_> {
                let projects_list = db_for_list.list_projects(None).map_err(map_core_err)?;
                let counts_by_project = db_for_list
                    .count_sessions_by_project()
                    .map_err(map_core_err)?;
                let project_map: HashMap<String, Project> = projects_list
                    .iter()
                    .map(|p| (p.project_id.as_str().to_string(), p.clone()))
                    .collect();
                let device_paths = read_device_paths_map(&paths_for_list);

                let mut projects = Vec::with_capacity(projects_list.len());
                for project in &projects_list {
                    let pid = project.project_id.as_str().to_string();
                    let session_count =
                        counts_by_project.get(&pid).copied().unwrap_or(0) as usize;
                    let local_paths = device_paths.get(&pid).cloned().unwrap_or_default();
                    projects.push(ProjectSummary {
                        meta: project_to_legacy_meta(project),
                        session_count,
                        local_paths,
                    });
                }
                projects.sort_by(|a, b| {
                    let fa = a
                        .meta
                        .get("fingerprint")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let fb = b
                        .meta
                        .get("fingerprint")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    fa.cmp(fb)
                });

                let session_items = db_for_list
                    .list_sessions(&SessionListFilter {
                        org_id: None,
                        project_id: project_filter_for_list,
                        harness: harness_filter,
                        include_archived: true,
                        limit: 2_000,
                        offset: 0,
                    })
                    .map_err(map_core_err)?;

                let heads_by_session = db_for_list
                    .list_all_heads_grouped()
                    .map_err(map_core_err)?;
                let tags_by_session = db_for_list
                    .list_all_active_tags_grouped()
                    .map_err(map_core_err)?;
                let dlp_by_session = db_for_list
                    .sum_dlp_redactions_by_session()
                    .map_err(map_core_err)?;

                let mut session_slug_by_id: HashMap<SessionId, String> = if include_live {
                    HashMap::with_capacity(session_items.len())
                } else {
                    HashMap::new()
                };

                let mut sessions = Vec::with_capacity(session_items.len());
                for item in session_items {
                    let sid = item.session.session_id;
                    if include_live {
                        session_slug_by_id.insert(sid, item.session.display_slug.clone());
                    }
                    let heads: &[SessionHead] = heads_by_session
                        .get(&sid)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    let tags: &[String] = tags_by_session
                        .get(&sid)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    let dlp_redactions_count = dlp_by_session.get(&sid).copied().unwrap_or(0);
                    let has_unhydrated_mirror = heads.iter().any(|h| {
                        h.has_native_mirror
                            && !h.native_mirror_hydrated
                            && !h.native_mirror_redacted
                    });

                    let head_summaries: Vec<SessionHeadSummary> =
                        heads.iter().map(session_head_to_summary).collect();
                    let primary_head = pick_primary_head(heads);
                    let artifact_count: u64 = primary_head
                        .map(|h| h.artifact_count)
                        .unwrap_or_else(|| {
                            heads.iter().map(|h| h.artifact_count).max().unwrap_or(0)
                        });
                    let merge_count = heads
                        .iter()
                        .filter(|h| {
                            h.forked_from
                                .as_ref()
                                .is_some_and(|f| f.reason == ForkReason::Synthesize)
                                || h.status == HeadStatus::Synthesized
                        })
                        .count();
                    let turn_count = primary_head
                        .map(|h| h.turn_count)
                        .unwrap_or(item.total_turn_count);
                    let last_turn_at = heads
                        .iter()
                        .filter_map(|h| h.last_turn_at.as_deref())
                        .max()
                        .map(ToString::to_string)
                        .or(item.latest_activity_at.clone());

                    let proj_fp = item.session.project_id.as_str().to_string();
                    let proj_name = project_map
                        .get(&proj_fp)
                        .map(|p| p.name.clone())
                        .unwrap_or_else(|| proj_fp.clone());

                    let meta = session_to_legacy_meta(&item.session, primary_head, tags);
                    let origin_device_id: Option<&str> = {
                        let trimmed = item.session.origin_device_id.trim();
                        if trimmed.is_empty() {
                            None
                        } else {
                            Some(trimmed)
                        }
                    };

                    sessions.push(json!({
                        "projectFingerprint": proj_fp,
                        "projectName": proj_name,
                        "meta": meta,
                        "turnCount": turn_count,
                        "artifactCount": artifact_count,
                        "mergeCount": merge_count,
                        "lastTurnAt": last_turn_at,
                        "sessionId": sid.to_string(),
                        "originDeviceId": origin_device_id,
                        "headCount": head_summaries.len(),
                        "heads": head_summaries,
                        "dlpRedactionsCount": dlp_redactions_count,
                        "hasUnhydratedMirror": has_unhydrated_mirror,
                    }));
                }

                Ok((projects, sessions, heads_by_session, session_slug_by_id))
            })
            .await
            .map_err(|e| IpcError::internal(format!("list_sessions task failed: {e}")))??;

        let (live_sessions, untracked_live_sessions) = if include_live {
            let env = self.adapter_env();
            let raw_live = self
                .list_live_sessions(harness_filter, include_subagents)
                .await;

            tokio::task::spawn_blocking(move || -> IpcResult<_> {
                let resolve_opts = ResolveProjectOptions {
                    home_dir: Some(env.home_dir.to_string_lossy().into_owned()),
                    is_macos: env.is_macos,
                };
                let bindings_map = if raw_live.is_empty() {
                    HashMap::new()
                } else {
                    db.list_all_bindings_map().map_err(map_core_err)?
                };
                let mut identity_cache: HashMap<Option<String>, ProjectIdentity> = HashMap::new();
                let antigravity_project_names = if raw_live
                    .iter()
                    .any(|s| matches!(s.harness, HarnessId::Antigravity | HarnessId::AgyCli))
                {
                    resolve_antigravity_project_name_map(&env)
                } else {
                    HashMap::new()
                };
                let mut live_sessions = Vec::with_capacity(raw_live.len());
                let mut untracked_live_sessions = Vec::new();

                for live in raw_live {
                    let identity = resolve_live_session_project_identity(
                        &live,
                        &resolve_opts,
                        &mut identity_cache,
                        &antigravity_project_names,
                    );
                    let live_fp = identity.project_id.as_str().to_string();
                    if let Some(ref want_fp) = project_filter {
                        if want_fp.as_str() != live_fp {
                            continue;
                        }
                    }

                    let binding = bindings_map.get(&(live.harness, live.conversation_id.clone()));

                    let (sync_state, tracked_slug, tracked_turn_count, tracked_updated_at) =
                        if let Some(b) = binding {
                            let slug =
                                if let Some(cached_slug) = session_slug_by_id.get(&b.session_id) {
                                    Some(cached_slug.clone())
                                } else {
                                    let fetched = db
                                        .get_session(b.session_id)
                                        .ok()
                                        .flatten()
                                        .map(|s| s.display_slug);
                                    if let Some(ref s) = fetched {
                                        session_slug_by_id.insert(b.session_id, s.clone());
                                    }
                                    fetched.or_else(|| Some(b.session_id.to_string()))
                                };
                            let head_from_map = heads_by_session
                                .get(&b.session_id)
                                .and_then(|hs| hs.iter().find(|h| h.head_id == b.head_id));
                            let fallback_head = if head_from_map.is_none() {
                                db.get_head(b.session_id, &b.head_id).ok().flatten()
                            } else {
                                None
                            };
                            let head = head_from_map.or(fallback_head.as_ref());
                            let tracked_turns = head
                                .map(|h| h.turn_count)
                                .unwrap_or(b.last_ingested_turn_cnt);
                            let tracked_upd = head
                                .and_then(|h| h.last_turn_at.clone())
                                .or_else(|| head.map(|h| hlc_to_iso(h.updated_hlc)))
                                .or_else(|| Some(b.bound_at.clone()));

                            let is_modified =
                                match (live.updated_mtime_ms, b.last_ingested_mtime_ms) {
                                    (Some(cur), Some(prev)) if cur > prev + 1000 => true,
                                    _ => live.step_count.is_some_and(|sc| {
                                        sc > tracked_turns && sc > b.last_ingested_turn_cnt
                                    }),
                                };
                            (
                                if is_modified { "modified" } else { "synced" },
                                slug,
                                tracked_turns,
                                tracked_upd,
                            )
                        } else {
                            ("untracked", None, 0, None)
                        };

                    let entry = json!({
                        "summary": {
                            "harness": live.harness.as_str(),
                            "conversationId": live.conversation_id,
                            "title": live.title,
                            "projectPath": live.project_path,
                            "workspacePaths": live.workspace_paths,
                            "updatedAt": live.updated_at,
                            "stepCount": live.step_count,
                            "status": live.status,
                            "harnessProjectId": live.harness_project_id,
                            "parentConversationId": live.parent_conversation_id,
                            "hasTranscript": live.has_transcript,
                            "hasNativeStore": live.has_native_store,
                        },
                        "projectFingerprint": live_fp,
                        "projectName": identity.name,
                        "syncState": sync_state,
                        "trackedSlug": tracked_slug,
                        "trackedTurnCount": tracked_turn_count,
                        "trackedUpdatedAt": tracked_updated_at,
                    });

                    if sync_state == "untracked" {
                        untracked_live_sessions.push(entry.clone());
                    }
                    live_sessions.push(entry);
                }

                Ok((live_sessions, untracked_live_sessions))
            })
            .await
            .map_err(|e| IpcError::internal(format!("list_sessions live task failed: {e}")))??
        } else {
            (Vec::new(), Vec::new())
        };

        Ok(ListSessionsResponse {
            projects,
            sessions,
            live_sessions,
            untracked_live_sessions,
        })
    }

    /// Loads detailed session state for a specific session and optional head (`headId`), including
    /// all sibling `heads`, `dlpAuditEvents`, causal turns, artifacts, context, and snapshot history.
    pub fn get_session_detail(
        &self,
        project_fingerprint: &str,
        session_slug: &str,
        session_id_opt: Option<&str>,
        head_id_opt: Option<&str>,
        _ref_name: Option<&str>,
    ) -> IpcResult<SessionDetailResponse> {
        let (db, cas, _clock) = self.open_store()?;
        let session =
            resolve_session(&db, session_id_opt, Some(project_fingerprint), Some(session_slug))?;
        let sid = session.session_id;
        let heads = db.list_heads(sid).map_err(map_core_err)?;
        let tags = db.list_active_session_tags(sid).unwrap_or_default();
        let dlp_audit_events: Vec<DlpAuditEventItem> = db
            .list_dlp_audit_events(sid)
            .unwrap_or_default()
            .into_iter()
            .map(dlp_audit_to_dto)
            .collect();

        let active_head = if let Some(hid_raw) = head_id_opt.map(str::trim).filter(|s| !s.is_empty())
        {
            heads
                .iter()
                .find(|h| h.head_id.as_str() == hid_raw)
                .ok_or_else(|| {
                    IpcError::not_found(format!(
                        "Head \"{hid_raw}\" not found on session \"{sid}\""
                    ))
                })?
                .clone()
        } else {
            pick_primary_head(&heads)
                .cloned()
                .ok_or_else(|| IpcError::not_found(format!("Session \"{sid}\" has no heads")))?
        };

        let hydrated = hydrate_head_snapshot_with_options(
            &db,
            cas.as_ref(),
            sid,
            &active_head.head_id,
            HydrateOptions {
                allow_unhydrated_chunks: true,
            },
        )
        .map_err(map_core_err)?;

        let turns: Vec<Value> = hydrated
            .turns
            .iter()
            .enumerate()
            .map(|(idx, t)| turn_to_frontend_value(t, (idx as u64) + 1))
            .collect();

        let artifacts: Vec<SessionArtifactEntry> = hydrated
            .artifacts
            .iter()
            .filter(|a| a.artifact_kind != ArtifactKind::Context)
            .map(|a| SessionArtifactEntry {
                relative_name: a.relative_path.clone(),
                is_blob_pointer: a.artifact_kind == ArtifactKind::NativeMirror || !a.hydrated,
                size_bytes: a.size_bytes,
                artifact_kind: Some(a.artifact_kind.as_str().to_string()),
                hydrated: Some(a.hydrated),
                dlp_status: Some(a.dlp_status.as_str().to_string()),
                is_native_mirror: matches!(a.artifact_kind, ArtifactKind::NativeMirror),
                dlp_redacted: matches!(
                    a.dlp_status,
                    DlpStatus::StrippedByPolicy | DlpStatus::Redacted
                ),
            })
            .collect();

        let context = hydrated.context_markdown.unwrap_or_default();

        // Synthesize turns across the session serve as v2 merge/synthesis records
        let merges: Vec<Value> = db
            .list_synthesize_turns_for_session(sid)
            .unwrap_or_default()
            .into_iter()
            .map(|t| {
                json!({
                    "schemaVersion": 2,
                    "id": t.turn_hash.as_str(),
                    "mergedAt": t.created_at,
                    "baseCommit": t.parent_turn_ids.first().map(|h| h.as_str()).unwrap_or(""),
                    "oursBranch": active_head.head_id.as_str(),
                    "oursCommit": t.parent_turn_ids.first().map(|h| h.as_str()).unwrap_or(""),
                    "theirsBranch": t.source_harness.as_str(),
                    "theirsCommit": t.parent_turn_ids.get(1).map(|h| h.as_str()).unwrap_or(""),
                    "strategy": "synthesize",
                    "conflictsResolved": [],
                    "summary": t.content,
                })
            })
            .collect();

        let snapshots = db
            .list_snapshots_for_head(sid, &active_head.head_id, 100)
            .unwrap_or_default();
        let commits: Vec<GitLogEntry> = snapshots
            .iter()
            .map(|snap| snapshot_to_log_entry(snap, &session, &active_head))
            .collect();

        let head_summaries: Vec<SessionHeadSummary> =
            heads.iter().map(session_head_to_summary).collect();
        let meta = session_to_legacy_meta(&session, Some(&active_head), &tags);

        let origin_device_id = {
            let trimmed = session.origin_device_id.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        };

        Ok(SessionDetailResponse {
            project_fingerprint: session.project_id.as_str().to_string(),
            session_id: Some(sid.to_string()),
            origin_device_id,
            active_head_id: Some(active_head.head_id.as_str().to_string()),
            heads: head_summaries,
            dlp_audit_events,
            meta,
            turns,
            artifacts,
            context,
            merges,
            commits,
        })
    }

    /// Ingests live sessions from enabled adapters directly into `V2Database` + `LocalCasStore`
    /// using `exported_session_to_ingest_request` + `ingest_exported_session`.
    pub async fn ingest_sessions(
        &self,
        params: IngestSessionsParams,
    ) -> IpcResult<IngestBatchSummary> {
        let (mut db, cas, clock) = self.open_store()?;
        let env = self.adapter_env();
        let registry = AdapterRegistry::with_all_defaults(env.clone());
        let device_id = self.resolve_device_id();
        let dlp_policy = self.resolve_dlp_policy();

        let harness_filter = match params
            .harness
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(h) => Some(
                HarnessId::from_str(h)
                    .map_err(|e| IpcError::invalid_input(format!("Invalid harness: {e}")))?,
            ),
            None => None,
        };

        let live_list = self.list_live_sessions(harness_filter, false).await;
        let resolve_opts = ResolveProjectOptions {
            home_dir: Some(env.home_dir.to_string_lossy().into_owned()),
            is_macos: env.is_macos,
        };
        let bindings_map = if live_list.is_empty() {
            HashMap::new()
        } else {
            db.list_all_bindings_map().map_err(map_core_err)?
        };
        let mut identity_cache: HashMap<Option<String>, ProjectIdentity> = HashMap::new();
        let antigravity_project_names = if live_list
            .iter()
            .any(|s| matches!(s.harness, HarnessId::Antigravity | HarnessId::AgyCli))
        {
            resolve_antigravity_project_name_map(&env)
        } else {
            HashMap::new()
        };

        let mut summary = IngestBatchSummary::default();
        let mut device_paths_updates: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

        for live in live_list {
            let harness_name = live.harness.as_str();
            let conv_id = live.conversation_id.clone();

            let identity = resolve_live_session_project_identity(
                &live,
                &resolve_opts,
                &mut identity_cache,
                &antigravity_project_names,
            );
            let live_fp = identity.project_id.as_str();

            if let Some(want_fp) = params
                .project_fingerprint
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if live_fp != want_fp {
                    continue;
                }
            }

            let existing_binding = bindings_map.get(&(live.harness, conv_id.clone()));
            let auto_mirror_rec = db
                .find_auto_mirror_by_target_conv(harness_name, &conv_id)
                .ok()
                .flatten();

            if let Some(want_slug) = params
                .session_slug
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let matches_conv = conv_id == want_slug;
                let matches_bound_slug = existing_binding.is_some_and(|b| {
                    b.session_id.to_string() == want_slug
                        || db
                            .get_session(b.session_id)
                            .ok()
                            .flatten()
                            .is_some_and(|s| s.display_slug == want_slug)
                });
                if !matches_conv && !matches_bound_slug {
                    continue;
                }
            }

            let needs_binary_mirror = requires_native_binary_mirror(harness_name);

            // Conservative mtime fast-skip unless explicitly forced or checkpoint requested.
            // - For binary-mirror harnesses (`antigravity`, `agy-cli`), perform an automatic
            //   one-time backfill whenever a live `.db`/`.pb` exists on disk and either:
            //   (a) an existing local head has `has_native_mirror == false && native_mirror_redacted == false`, or
            //   (b) under personal default `DlpBinaryAction::AllowWithWarning`, an older local head
            //       was previously stripped (`native_mirror_redacted == true`).
            // - For auto-mirrored targets, never fast-skip when `step_count` exceeds the mirrored
            //   turn watermark so same-millisecond user continuations are always inspected.
            let allow_redacted_backfill =
                dlp_policy.binary_action == DlpBinaryAction::AllowWithWarning;
            let mut is_native_mirror_backfill = false;
            if !params.force && params.checkpoint_name.is_none() {
                if let Some(b) = existing_binding {
                    let needs_native_mirror_backfill = needs_binary_mirror
                        && auto_mirror_rec.is_none()
                        && db
                            .get_head(b.session_id, &b.head_id)
                            .ok()
                            .flatten()
                            .is_some_and(|h| {
                                (!h.has_native_mirror && !h.native_mirror_redacted)
                                    || (allow_redacted_backfill && h.native_mirror_redacted)
                            })
                        && binary_mirror_local_mtime_ms(&env, live.harness, &conv_id).is_some();
                    is_native_mirror_backfill = needs_native_mirror_backfill;
                    let mirror_may_have_continued = auto_mirror_rec.as_ref().is_some_and(|rec| {
                        live.step_count
                            .is_some_and(|sc| (sc as usize) > rec.target_turn_count)
                    });
                    let needs_project_reclassify = !identity.project_id.is_global()
                        && (b.bound_project_id.is_global()
                            || db
                                .get_session(b.session_id)
                                .ok()
                                .flatten()
                                .is_some_and(|s| s.project_id.is_global())
                            || db
                                .get_project(&identity.project_id)
                                .ok()
                                .flatten()
                                .is_some_and(|p| p.name != identity.name));
                    if !needs_native_mirror_backfill
                        && !mirror_may_have_continued
                        && !needs_project_reclassify
                    {
                        let unchanged_mtime =
                            match (live.updated_mtime_ms, b.last_ingested_mtime_ms) {
                                (Some(cur), Some(prev)) => cur <= prev,
                                _ => false,
                            };
                        let unchanged_turns = live
                            .step_count
                            .is_none_or(|sc| sc <= b.last_ingested_turn_cnt);
                        if unchanged_mtime && unchanged_turns {
                            summary.unchanged += 1;
                            continue;
                        }
                    }
                }
            }

            let Some(adapter) = registry.get(live.harness) else {
                continue;
            };

            // Binary-mirror harnesses (`antigravity`, `agy-cli`) ALWAYS capture their native
            // `.db`/`.pb` mirrors even during automatic daemon ticks (`include_native_mirror: false`)
            // so 100% of sessions remain natively restorable on other devices.
            let export_opts = ExportOptions {
                env: Some(env.clone()),
                include_tool_results: true,
                include_system_messages: true,
                include_native_mirror: params.include_native_mirror || needs_binary_mirror,
                include_full_transcript: params.include_full_transcript,
                since_step_index: None,
            };

            let exported = match std::panic::AssertUnwindSafe(
                adapter.export_session(&conv_id, &export_opts),
            )
            .catch_unwind()
            .await
            {
                Ok(Ok(exp)) => exp,
                Ok(Err(err)) => {
                    summary.failed += 1;
                    let msg = format!(
                        "[ingest] warning: skipping session harness={harness_name} session={conv_id} (export failed: {err})"
                    );
                    eprintln!("{msg}");
                    crate::sync_service::append_sync_log(&self.paths.v2_sync_log_path, &msg);
                    continue;
                }
                Err(panic_payload) => {
                    summary.failed += 1;
                    let panic_msg =
                        crate::sync_service::format_panic_payload(panic_payload.as_ref());
                    let msg = format!(
                        "[ingest] warning: skipping session harness={harness_name} session={conv_id} (export panicked: {panic_msg})"
                    );
                    eprintln!("{msg}");
                    crate::sync_service::append_sync_log(&self.paths.v2_sync_log_path, &msg);
                    continue;
                }
            };

            // Echo-loop guard: if this live conversation was created by Huma auto-mirroring
            // and the user has NOT added a real non-empty `TurnRole::User` turn beyond the
            // mirrored turn count, skip re-ingesting (0 duplicate sessions, 0 spurious forks when
            // Antigravity LS appends internal checkpoint/system/assistant steps, 0 outbox churn).
            let exported_turn_count = exported.turns.len();
            let continuation_mirror: Option<AutoMirrorRecord> =
                if let Some(ref rec) = auto_mirror_rec {
                    if exported_turn_count <= rec.target_turn_count {
                        summary.unchanged += 1;
                        continue;
                    }
                    let already_forked_locally = existing_binding
                        .and_then(|b| {
                            let src_sid = SessionId::from_str(&rec.source_session_id).ok()?;
                            let src_hid = HeadId::parse(&rec.source_head_id).ok()?;
                            if b.session_id == src_sid && b.head_id != src_hid {
                                db.get_head(src_sid, &b.head_id).ok().flatten()
                            } else {
                                None
                            }
                        })
                        .is_some_and(|h| h.harness == live.harness && h.owner_device_id == device_id);
                    let has_new_user_turn = exported
                        .turns
                        .get(rec.target_turn_count..)
                        .unwrap_or(&[])
                        .iter()
                        .any(|t| matches!(t.role, TurnRole::User) && !t.content.trim().is_empty());
                    if !already_forked_locally && !has_new_user_turn {
                        // Advance watermarks for internal non-user steps so subsequent daemon
                        // ticks stay cleanly synced without re-checking or spawning empty forks.
                        let _ingest_guard = self
                            .maintenance_lock
                            .read()
                            .unwrap_or_else(|e| e.into_inner());
                        let mut updated_rec = rec.clone();
                        updated_rec.target_turn_count = exported_turn_count;
                        if let Some(mtime) = live.updated_mtime_ms {
                            updated_rec.target_file_mtime_ms = Some(
                                updated_rec
                                    .target_file_mtime_ms
                                    .map_or(mtime, |prev| prev.max(mtime)),
                            );
                        }
                        let _ = db.upsert_auto_mirror_record(&updated_rec);
                        if let Some(b) = existing_binding {
                            let mut updated_binding = b.clone();
                            if let Some(mtime) = live.updated_mtime_ms {
                                updated_binding.last_ingested_mtime_ms = Some(
                                    updated_binding
                                        .last_ingested_mtime_ms
                                        .map_or(mtime, |prev| prev.max(mtime)),
                                );
                            }
                            updated_binding.last_ingested_turn_cnt = updated_binding
                                .last_ingested_turn_cnt
                                .max(exported_turn_count as u64)
                                .max(live.step_count.unwrap_or(0));
                            let _ = db.upsert_binding(&updated_binding);
                        }
                        summary.unchanged += 1;
                        continue;
                    }
                    Some(rec.clone())
                } else {
                    None
                };

            let ingest_step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ingest_guard = self
                    .maintenance_lock
                    .read()
                    .unwrap_or_else(|e| e.into_inner());

                let (effective_exported, effective_identity) =
                    if let Some(ref mirror_rec) = continuation_mirror {
                        let src_sid = SessionId::from_str(&mirror_rec.source_session_id)
                            .map_err(|e| {
                                IpcError::internal(format!(
                                    "Invalid auto-mirror source_session_id: {e}"
                                ))
                            })?;
                        let src_hid = HeadId::parse(&mirror_rec.source_head_id).map_err(|e| {
                            IpcError::internal(format!("Invalid auto-mirror source_head_id: {e}"))
                        })?;

                        // Ensure this mirrored conversation is bound to its own local continuation
                        // fork head under `src_sid` so we NEVER mutate or overwrite `src_hid`.
                        let already_forked_locally = db
                            .find_binding(live.harness, &conv_id)
                            .map_err(map_core_err)?
                            .and_then(|b| {
                                if b.session_id == src_sid && b.head_id != src_hid {
                                    db.get_head(src_sid, &b.head_id).ok().flatten()
                                } else {
                                    None
                                }
                            })
                            .is_some_and(|h| {
                                h.harness == live.harness && h.owner_device_id == device_id
                            });

                        if !already_forked_locally {
                            let src_head = db
                                .get_head(src_sid, &src_hid)
                                .map_err(map_core_err)?
                                .ok_or_else(|| {
                                    IpcError::not_found(format!(
                                        "Auto-mirror source head {src_sid}/{src_hid} not found"
                                    ))
                                })?;
                            let fork_reason = if src_head.harness != live.harness {
                                ForkReason::CrossHarnessHandoff
                            } else {
                                ForkReason::ConcurrentContinuation
                            };
                            create_explicit_fork(
                                &ExplicitForkRequest {
                                    session_id: src_sid,
                                    source_head_id: src_hid.clone(),
                                    target_device_id: device_id.clone(),
                                    target_owner_actor_id: None,
                                    target_harness: live.harness,
                                    branch_name: None,
                                    fork_reason,
                                    target_conversation_id: Some(conv_id.clone()),
                                    bind_locally: true,
                                    created_at: None,
                                },
                                &db,
                                cas.as_ref(),
                                &clock,
                            )
                            .map_err(map_core_err)?;
                        }

                        // Count turns already ingested onto this continuation fork after its fork point
                        // so only genuinely new turns are appended onto the causal DAG.
                        let active_binding = db
                            .find_binding(live.harness, &conv_id)
                            .map_err(map_core_err)?
                            .ok_or_else(|| {
                                IpcError::internal(format!(
                                    "Missing continuation binding for {harness_name}/{conv_id}"
                                ))
                            })?;
                        let active_head = db
                            .get_head(src_sid, &active_binding.head_id)
                            .map_err(map_core_err)?
                            .ok_or_else(|| {
                                IpcError::not_found(format!(
                                    "Continuation head {src_sid}/{} not found",
                                    active_binding.head_id
                                ))
                            })?;
                        let chain = db
                            .get_head_turn_chain(src_sid, &active_head.head_id)
                            .map_err(map_core_err)?;
                        let already_continued_turns = match active_head
                            .forked_from
                            .as_ref()
                            .and_then(|f| f.turn_hash.as_ref())
                        {
                            Some(fork_tip) => chain
                                .iter()
                                .position(|t| &t.turn_hash == fork_tip)
                                .map(|pos| chain.len().saturating_sub(pos + 1))
                                .unwrap_or(0),
                            None => chain.len(),
                        };

                        let skip_prefix = mirror_rec
                            .target_turn_count
                            .saturating_add(already_continued_turns);
                        if exported.turns.len() <= skip_prefix && params.checkpoint_name.is_none() {
                            return Ok(None);
                        }

                        let mut trimmed_exported = exported.clone();
                        trimmed_exported.turns = if skip_prefix < exported.turns.len() {
                            exported.turns[skip_prefix..].to_vec()
                        } else {
                            Vec::new()
                        };

                        let mut resolved_identity = identity.clone();
                        if let Ok(Some(orig_sess)) = db.get_session(src_sid) {
                            trimmed_exported.title = orig_sess.title.clone();
                            if let Ok(Some(orig_proj)) = db.get_project(&orig_sess.project_id) {
                                resolved_identity =
                                    project_to_identity(&orig_proj, live.project_path.clone());
                            }
                        }

                        (trimmed_exported, resolved_identity)
                    } else {
                        (exported.clone(), identity.clone())
                    };

                // Binary-mirror harnesses (`antigravity`, `agy-cli`) must promote `Auto` snapshots
                // to `HeadLatest` so `ingest_exported_session` (`SnapshotKind::captures_native_mirror`)
                // actually packages and uploads `.db`/`.pb` mirrors instead of dropping them per ADR-5.
                let effective_snapshot_kind = if needs_binary_mirror {
                    match params.snapshot_kind {
                        Some(SnapshotKind::Auto) | None => SnapshotKind::HeadLatest,
                        Some(other) => other,
                    }
                } else {
                    params.snapshot_kind.unwrap_or(SnapshotKind::HeadLatest)
                };

                let mut bridge_opts = IngestBridgeOptions::for_device(&device_id)
                    .with_adapter_env(&env)
                    .with_project_identity(effective_identity)
                    .with_snapshot_kind(effective_snapshot_kind);

                if let Some(mtime) = live.updated_mtime_ms {
                    bridge_opts = bridge_opts.with_source_mtime_ms(mtime);
                }
                if let Some(ref cp) = params.checkpoint_name {
                    bridge_opts = bridge_opts.with_checkpoint_name(cp.clone());
                }

                let ingest_req =
                    exported_session_to_ingest_request(&effective_exported, &bridge_opts);

                ingest_exported_session(
                    &ingest_req,
                    &db,
                    cas.as_ref(),
                    &clock,
                    self.dlp_scanner.as_ref(),
                    &dlp_policy,
                )
                .map(Some)
                .map_err(map_core_err)
            }));

            let outcome = match ingest_step {
                Ok(Ok(Some(outcome))) => outcome,
                Ok(Ok(None)) => {
                    summary.unchanged += 1;
                    continue;
                }
                Ok(Err(err)) => {
                    summary.failed += 1;
                    let readable = crate::sync_service::format_ipc_error_readable(&err);
                    let msg = format!(
                        "[ingest] warning: skipping session harness={harness_name} session={conv_id} (ingest failed: {readable})"
                    );
                    eprintln!("{msg}");
                    crate::sync_service::append_sync_log(&self.paths.v2_sync_log_path, &msg);
                    continue;
                }
                Err(panic_payload) => {
                    summary.failed += 1;
                    let panic_msg =
                        crate::sync_service::format_panic_payload(panic_payload.as_ref());
                    let msg = format!(
                        "[ingest] warning: skipping session harness={harness_name} session={conv_id} (ingest panicked: {panic_msg})"
                    );
                    eprintln!("{msg}");
                    crate::sync_service::append_sync_log(&self.paths.v2_sync_log_path, &msg);
                    // Defensive recovery: if a panic unwound while holding either V2Database's
                    // write (`conn`) or read (`read_conn`) mutex, clear `db_slot` and reopen a
                    // fresh handle so subsequent sessions and cloud sync stay healthy.
                    let db_healthy = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _ = db.with_raw_connection(|_| Ok(()));
                        let _ = db.count_sessions(None);
                    }))
                    .is_ok();
                    if !db_healthy {
                        *self.db_slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
                        if let Ok((fresh_db, _, _)) = self.open_store() {
                            db = fresh_db;
                        }
                    }
                    continue;
                }
            };

            if needs_binary_mirror && continuation_mirror.is_none() {
                let _ingest_guard = self
                    .maintenance_lock
                    .read()
                    .unwrap_or_else(|e| e.into_inner());
                // Guard against inconsistent prior head rows where `native_mirror_redacted` stayed
                // `true` even though the re-ingest returned unredacted via the zero-noop path.
                if is_native_mirror_backfill && !outcome.native_mirror_redacted {
                    if let Ok(Some(mut h)) = db.get_head(outcome.session_id, &outcome.head_id) {
                        if h.native_mirror_redacted {
                            h.native_mirror_redacted = false;
                            let _ = db.upsert_head(&h);
                        }
                    }
                }
                // For Antigravity / Agy-CLI, `live.step_count` counts raw steps (which often
                // exceed `exported.turns.len()`). Recording `max(turn_cnt, step_count)` prevents
                // subsequent daemon ticks from repeatedly bypassing the mtime fast-skip and
                // re-triggering `AllowWithWarning` binary DLP warnings in an infinite loop.
                if let Some(sc) = live.step_count {
                    if let Ok(Some(mut b)) = db.find_binding(live.harness, &conv_id) {
                        if sc > b.last_ingested_turn_cnt {
                            b.last_ingested_turn_cnt = sc;
                            if let Some(mtime) = live.updated_mtime_ms {
                                b.last_ingested_mtime_ms = Some(
                                    b.last_ingested_mtime_ms
                                        .map_or(mtime, |prev| prev.max(mtime)),
                                );
                            }
                            let _ = db.upsert_binding(&b);
                        }
                    }
                }
            }

            if outcome.created_new_session {
                summary.created += 1;
            } else if outcome.turns_added > 0
                || outcome.artifacts_stored > 0
                || params.checkpoint_name.is_some()
            {
                summary.updated += 1;
            } else {
                summary.unchanged += 1;
            }

            summary.total_turns_added += outcome.turns_added;
            summary.total_artifacts_written += outcome.artifacts_stored;
            summary.dlp_findings_count += outcome.dlp_findings_count;
            summary.latest_snapshot_hash = Some(outcome.snapshot_hash.to_string());
            if let Ok(Some(sess)) = db.get_session(outcome.session_id) {
                summary.latest_session_slug = Some(sess.display_slug);
            }

            // Record non-TCC local project path into local-only device-paths.json
            if let Some(ref proj_path) = live.project_path {
                let home_str = env.home_dir.to_string_lossy();
                if !is_macos_tcc_protected_path_for(proj_path, Some(&home_str), env.is_macos) {
                    device_paths_updates
                        .entry(outcome.project_id.as_str().to_string())
                        .or_default()
                        .insert(proj_path.clone());
                }
            }
        }

        if !device_paths_updates.is_empty() {
            let _ = merge_device_paths(&self.paths, &device_paths_updates);
        }

        Ok(summary)
    }

    /// Executes `snapshot_now` in pure Rust and returns the exact `SnapshotResult` JSON contract.
    pub async fn snapshot_now(&self, params: IngestSessionsParams) -> IpcResult<Value> {
        let config = load_config(&self.paths)?;
        let branch = config
            .get("defaultBranch")
            .and_then(Value::as_str)
            .unwrap_or("main")
            .to_string();
        let msg = params
            .message
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "Snapshot captured by Huma v2".to_string());

        let batch = self.ingest_sessions(params).await?;
        let committed = batch.created > 0 || batch.updated > 0 || batch.total_turns_added > 0;
        let sha = batch.latest_snapshot_hash.clone();
        let short_sha = sha
            .as_deref()
            .map(|s| s.chars().take(7).collect::<String>());

        Ok(json!({
            "committed": committed,
            "reason": if committed { Value::Null } else { json!("No new session changes detected") },
            "sha": sha,
            "shortSha": short_sha,
            "branch": branch,
            "message": msg,
            "filesCommitted": batch.total_turns_added + batch.total_artifacts_written,
            "ingestion": {
                "created": batch.created,
                "updated": batch.updated,
                "unchanged": batch.unchanged,
                "failed": batch.failed,
                "totalTurnsAdded": batch.total_turns_added,
                "totalArtifactsWritten": batch.total_artifacts_written,
                "artifactsSkipped": batch.artifacts_skipped,
            }
        }))
    }

    /// Instant SQLite FTS5 (+ short CJK LIKE fallback) full-text search across sessions and turns.
    pub fn search_sessions(
        &self,
        query: &str,
        project_fingerprint: Option<&str>,
        harness: Option<&str>,
        limit: usize,
    ) -> IpcResult<SearchSessionsResult> {
        let (db, _cas, _clock) = self.open_store()?;
        search_sessions_on_db(&db, query, project_fingerprint, harness, limit)
    }

    /// Queries DLP audit events for a specific session/head or globally across all sessions.
    pub fn get_dlp_audit(
        &self,
        session_id_opt: Option<&str>,
        head_id_opt: Option<&str>,
        limit: usize,
    ) -> IpcResult<Vec<DlpAuditEventItem>> {
        let (db, _cas, _clock) = self.open_store()?;
        let effective_limit = limit.clamp(1, 500);
        let head_filter = head_id_opt.map(str::trim).filter(|s| !s.is_empty());

        if let Some(sid_raw) = session_id_opt.map(str::trim).filter(|s| !s.is_empty()) {
            let sid = SessionId::from_str(sid_raw)
                .map_err(|e| IpcError::invalid_input(format!("Invalid sessionId: {e}")))?;
            let events = db.list_dlp_audit_events(sid).map_err(map_core_err)?;
            return Ok(events
                .into_iter()
                .filter(|ev| head_filter.is_none_or(|hf| ev.head_id.as_str() == hf))
                .take(effective_limit)
                .map(dlp_audit_to_dto)
                .collect());
        }

        let events = db
            .with_read_connection(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, session_id, head_id, target_kind, target_ref, rule_id,
                            action_taken, match_count, created_at
                     FROM dlp_audit_events
                     ORDER BY created_at DESC, id DESC
                     LIMIT ?1",
                )?;
                let mut rows = stmt.query(rusqlite::params![effective_limit as i64])?;
                let mut out = Vec::new();
                while let Some(row) = rows.next()? {
                    let head_id: String = row.get(2)?;
                    if head_filter.is_some_and(|hf| hf != head_id) {
                        continue;
                    }
                    let row_id: i64 = row.get(0)?;
                    out.push(DlpAuditEventItem {
                        id: row_id.to_string(),
                        session_id: row.get(1)?,
                        head_id,
                        target_kind: row.get(3)?,
                        target_ref: row.get(4)?,
                        rule_id: row.get(5)?,
                        action_taken: row.get(6)?,
                        match_count: row.get::<_, i64>(7)?.max(0) as u32,
                        created_at: row.get(8)?,
                    });
                }
                Ok(out)
            })
            .map_err(map_core_err)?;

        Ok(events)
    }

    /// Explicitly synthesizes `>= 2` heads of a session into a new continuation head with a
    /// multi-parent `TurnType::Synthesize` DAG node.
    pub fn synthesize_heads(
        &self,
        session_id: &str,
        source_head_ids: Vec<String>,
        title: Option<String>,
        summary: Option<String>,
        target_harness: Option<String>,
    ) -> IpcResult<SynthesizeHeadsResult> {
        let (db, cas, clock) = self.open_store()?;
        let sid = SessionId::from_str(session_id.trim())
            .map_err(|e| IpcError::invalid_input(format!("Invalid sessionId: {e}")))?;

        let session = db
            .get_session(sid)
            .map_err(map_core_err)?
            .ok_or_else(|| IpcError::not_found(format!("Session not found: {sid}")))?;

        if source_head_ids.len() < 2 {
            return Err(IpcError::invalid_input(
                "At least 2 source head IDs are required to synthesize.",
            ));
        }

        let parsed_heads: Vec<HeadId> = source_head_ids
            .iter()
            .map(|h| {
                HeadId::parse(h.trim())
                    .map_err(|e| IpcError::invalid_input(format!("Invalid headId \"{h}\": {e}")))
            })
            .collect::<IpcResult<Vec<_>>>()?;

        let harness = match target_harness
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(h) => HarnessId::from_str(h)
                .map_err(|e| IpcError::invalid_input(format!("Invalid targetHarness: {e}")))?,
            None => db
                .get_head(sid, &parsed_heads[0])
                .ok()
                .flatten()
                .map(|h| h.harness)
                .unwrap_or(session.origin_harness),
        };

        let clean_title = title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let clean_summary = summary
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        let content = match (&clean_title, &clean_summary) {
            (Some(t), Some(s)) => format!("# {t}\n\n{s}"),
            (Some(t), None) => format!("# {t}\n\nSynthesized {} heads.", parsed_heads.len()),
            (None, Some(s)) => s.clone(),
            (None, None) => format!(
                "Synthesized {} heads into a unified continuation.",
                parsed_heads.len()
            ),
        };

        let branch_name = clean_title.as_deref().map(|t| {
            let slug = huma_core::ids::display_slugify(t, "synth", 24);
            format!("synth-{slug}")
        });

        let dlp_policy = self.resolve_dlp_policy();
        let req = SynthesizeRequest {
            session_id: sid,
            source_head_ids: parsed_heads,
            device_id: self.resolve_device_id(),
            owner_actor_id: None,
            harness,
            branch_name,
            content,
            note_summary: clean_summary.or(clean_title),
            model: None,
            created_at: None,
            mark_sources_synthesized: false,
        };

        let _ingest_guard = self
            .maintenance_lock
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let outcome = core_synthesize_heads(
            &req,
            &db,
            cas.as_ref(),
            &clock,
            self.dlp_scanner.as_ref(),
            &dlp_policy,
        )
        .map_err(map_core_err)?;

        Ok(SynthesizeHeadsResult {
            session_id: sid.to_string(),
            new_head_id: outcome.head.head_id.as_str().to_string(),
            turn_hash: outcome.synthesize_turn.turn_hash.to_string(),
            snapshot_hash: outcome.snapshot.snapshot_hash.to_string(),
        })
    }

    /// Hydrates a head's missing chunks using an already-constructed `ModeASyncEngine`,
    /// reusing its verified vault cache across multiple sessions in a pass.
    async fn hydrate_head_with_engine(
        &self,
        db: &V2Database,
        cas: &LocalCasStore,
        resolved_remote_name: &str,
        sync_engine: &huma_storage::mode_a::ModeASyncEngine,
        head: &SessionHead,
    ) -> IpcResult<HydrateHeadResult> {
        let sid = head.session_id;
        let hid = &head.head_id;

        let missing_local_chunks = count_missing_local_chunks(db, cas, head)?;
        if missing_local_chunks == 0 {
            if head.has_native_mirror && !head.native_mirror_hydrated && !head.native_mirror_redacted
            {
                let mut updated = head.clone();
                updated.native_mirror_hydrated = true;
                let _ = db.upsert_head(&updated);
            }
            return Ok(HydrateHeadResult {
                session_id: sid.to_string(),
                head_id: hid.as_str().to_string(),
                chunks_downloaded: 0,
                bytes_downloaded: 0,
                hydrated: true,
            });
        }

        let report = sync_engine
            .hydrate_head_on_demand(db, cas, resolved_remote_name, sid, hid)
            .await
            .map_err(|e| {
                IpcError::with_detail(
                    "HYDRATE_ERROR",
                    "Failed to hydrate head chunks",
                    e.to_string(),
                )
            })?;

        Ok(HydrateHeadResult {
            session_id: sid.to_string(),
            head_id: hid.as_str().to_string(),
            chunks_downloaded: report.chunks_fetched,
            bytes_downloaded: report.bytes_fetched,
            hydrated: report.native_mirror_hydrated
                || count_missing_local_chunks(db, cas, head).unwrap_or(1) == 0,
        })
    }

    /// Lazily hydrates a head's missing chunks on demand from a Mode A personal remote
    /// (or confirms local hydration when all chunks are already cached).
    pub async fn hydrate_head(
        &self,
        session_id: &str,
        head_id: &str,
        remote_name: Option<&str>,
    ) -> IpcResult<HydrateHeadResult> {
        let (db, cas, _clock) = self.open_store()?;
        let sid = SessionId::from_str(session_id.trim())
            .map_err(|e| IpcError::invalid_input(format!("Invalid sessionId: {e}")))?;
        let hid = HeadId::parse(head_id.trim())
            .map_err(|e| IpcError::invalid_input(format!("Invalid headId: {e}")))?;

        let head = db
            .get_head(sid, &hid)
            .map_err(map_core_err)?
            .ok_or_else(|| IpcError::not_found(format!("Head not found: {sid}/{hid}")))?;

        // Fast path: all required chunks already present locally in CAS (avoid building ModeASyncEngine)
        let missing_local_chunks = count_missing_local_chunks(&db, &cas, &head)?;
        if missing_local_chunks == 0 {
            if head.has_native_mirror && !head.native_mirror_hydrated && !head.native_mirror_redacted
            {
                let mut updated = head.clone();
                updated.native_mirror_hydrated = true;
                let _ = db.upsert_head(&updated);
            }
            return Ok(HydrateHeadResult {
                session_id: sid.to_string(),
                head_id: hid.as_str().to_string(),
                chunks_downloaded: 0,
                bytes_downloaded: 0,
                hydrated: true,
            });
        }

        let (resolved_name, sync_engine, _hydration_mode) =
            crate::remotes::build_mode_a_engine(&self.paths, remote_name).await?;
        self.hydrate_head_with_engine(&db, &cas, &resolved_name, &sync_engine, &head)
            .await
    }

    /// Restores a session head into a local harness with multi-head coexistence (UUIDv5 anti-overwrite
    /// routing + automatic lazy hydration + Pi multi-head tree restore).
    #[allow(clippy::too_many_arguments)]
    pub async fn checkout_session(
        &self,
        target: &str,
        project_fingerprint: Option<&str>,
        session_slug: Option<&str>,
        session_id_opt: Option<&str>,
        head_id_opt: Option<&str>,
        target_conversation_id_opt: Option<&str>,
        to: Option<&str>,
        mode: Option<&str>,
        force: bool,
        dry_run: bool,
        out_dir: Option<&str>,
    ) -> IpcResult<Value> {
        let (db, cas, _clock) = self.open_store()?;
        let session = resolve_session(
            &db,
            session_id_opt.or(Some(target)),
            project_fingerprint,
            session_slug.or(Some(target)),
        )?;
        let sid = session.session_id;
        let heads = db.list_heads(sid).map_err(map_core_err)?;
        let active_head = if let Some(hid_raw) = head_id_opt.map(str::trim).filter(|s| !s.is_empty())
        {
            heads
                .iter()
                .find(|h| h.head_id.as_str() == hid_raw)
                .ok_or_else(|| {
                    IpcError::not_found(format!(
                        "Head \"{hid_raw}\" not found on session \"{sid}\""
                    ))
                })?
                .clone()
        } else {
            pick_primary_head(&heads)
                .cloned()
                .ok_or_else(|| IpcError::not_found(format!("Session \"{sid}\" has no heads")))?
        };

        let restore_mode = match mode.map(str::trim).filter(|s| !s.is_empty()) {
            Some("native") => RestoreMode::Native,
            Some("conversation-service") => RestoreMode::ConversationService,
            Some("handoff") => RestoreMode::Handoff,
            Some("agy-cli") => RestoreMode::AgyCli,
            _ => RestoreMode::Auto,
        };

        let (target_harness, effective_mode) = match to.map(str::trim).filter(|s| !s.is_empty()) {
            Some("handoff") => (active_head.harness, RestoreMode::Handoff),
            Some(h) => (
                HarnessId::from_str(h)
                    .map_err(|e| IpcError::invalid_input(format!("Invalid target harness: {e}")))?,
                restore_mode,
            ),
            None => (active_head.harness, restore_mode),
        };

        // Auto-hydrate on demand before native restore if a remote is configured
        if effective_mode != RestoreMode::Handoff
            && !dry_run
            && active_head.has_native_mirror
            && !active_head.native_mirror_hydrated
            && !active_head.native_mirror_redacted
        {
            let _ = self
                .hydrate_head(&sid.to_string(), active_head.head_id.as_str(), None)
                .await;
        }

        // Resolve collision-free destination conversation ID
        let resolved_conv_id = if let Some(explicit_cid) = target_conversation_id_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let binding = LocalHeadBinding {
                harness: target_harness,
                source_conversation_id: explicit_cid.to_string(),
                session_id: sid,
                head_id: active_head.head_id.clone(),
                bound_project_id: session.project_id.clone(),
                last_ingested_mtime_ms: None,
                last_ingested_turn_cnt: active_head.turn_count,
                bound_at: now_iso_string(),
            };
            if !dry_run {
                let _ = db.upsert_binding(&binding);
            }
            explicit_cid.to_string()
        } else {
            let resolution =
                resolve_restore_target_conversation_id(&db, target_harness, &active_head, false)
                    .map_err(map_core_err)?;
            resolution.target_conversation_id
        };

        let hydrated = hydrate_head_snapshot_with_options(
            &db,
            cas.as_ref(),
            sid,
            &active_head.head_id,
            HydrateOptions {
                allow_unhydrated_chunks: true,
            },
        )
        .map_err(map_core_err)?;

        // Tree-native multi-head restore for `pi` / `pi-desktop`: attach sibling heads.
        // Strip historical `usage` on restored native files so external usage trackers (e.g.
        // Magpie, ccusage) never double-count already-billed turns across agents/devices.
        let mut bridge_opts = HydrateBridgeOptions::default().with_strip_usage(true);
        if matches!(target_harness, HarnessId::Pi | HarnessId::PiDesktop) && heads.len() > 1 {
            let mut extra = Vec::new();
            for sibling in &heads {
                if sibling.head_id == active_head.head_id {
                    continue;
                }
                if let Ok(sib_hydrated) = hydrate_head_snapshot_with_options(
                    &db,
                    cas.as_ref(),
                    sid,
                    &sibling.head_id,
                    HydrateOptions {
                        allow_unhydrated_chunks: true,
                    },
                ) {
                    extra.push(sib_hydrated);
                }
            }
            bridge_opts = bridge_opts.with_additional_heads(extra);
        }

        let snapshot = hydrated_head_data_to_snapshot_with_options(hydrated, bridge_opts)
            .map_err(|e| IpcError::internal(format!("Failed preparing restore snapshot: {e}")))?;

        let env = self.adapter_env();
        let registry = AdapterRegistry::with_all_defaults(env.clone());
        let adapter = registry.get(target_harness).ok_or_else(|| {
            IpcError::not_found(format!(
                "No adapter registered for harness \"{}\"",
                target_harness.as_str()
            ))
        })?;

        let device_paths = read_device_paths_map(&self.paths);
        let target_project_path = device_paths
            .get(session.project_id.as_str())
            .and_then(|v| v.first())
            .map(PathBuf::from);

        let restore_opts = RestoreOptions {
            env: Some(env),
            target_project_path,
            target_conversation_id: Some(resolved_conv_id),
            mode: effective_mode,
            model: None,
            out_dir: out_dir
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(expand_tilde),
            dry_run,
            force,
        };

        let result = adapter
            .restore_head(&snapshot, &restore_opts)
            .await
            .map_err(|e| {
                IpcError::with_detail("RESTORE_ERROR", "Failed to restore session head", e.to_string())
            })?;

        let mut restored_files: Vec<String> = Vec::new();
        if let Some(ref p) = result.native_path {
            restored_files.push(p.to_string_lossy().into_owned());
        }
        if let Some(ref p) = result.handoff_path {
            restored_files.push(p.to_string_lossy().into_owned());
        }

        Ok(json!({
            "kind": "session_restored",
            "restore": {
                "harness": result.harness.as_str(),
                "mode": format_restore_mode(result.mode),
                "conversationId": result.conversation_id,
                "launchCommand": result.launch_command,
                "instructions": result.instructions,
                "handoffPath": result.handoff_path.as_ref().map(|p| p.to_string_lossy().into_owned()),
                "nativePath": result.native_path.as_ref().map(|p| p.to_string_lossy().into_owned()),
                "backupPath": result.backup_path.as_ref().map(|p| p.to_string_lossy().into_owned()),
                "restoredFiles": restored_files,
                "warnings": result.warnings,
            }
        }))
    }

    // -----------------------------------------------------------------------
    // Per-Agent Auto-Mirroring (`harnesses.<slug>.autoMirror`, v2.2.0)
    // -----------------------------------------------------------------------

    /// Reconciles mirrored Antigravity conversations against `conversation_summaries.db` and
    /// `agyhub_summaries_proto.pb`: repairs stale `"outside-of-project"` `project_id`s and
    /// atomically re-injects any summaries wiped by Antigravity `language_server` RAM flushes.
    pub fn reconcile_antigravity_mirrors(
        &self,
        skip_if_ls_running: bool,
    ) -> Result<huma_adapters::AntigravityProtoReconcileReport, String> {
        let _reconcile_guard = self
            .antigravity_reconcile_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        if !self.paths.is_initialized() {
            return Ok(huma_adapters::AntigravityProtoReconcileReport::default());
        }

        let (db, _, _) = self.open_store().map_err(|e| e.message)?;
        let targets = db
            .list_auto_mirror_reconcile_targets("antigravity")
            .map_err(|e| e.to_string())?;
        if targets.is_empty() {
            self.antigravity_proto_reconcile_pending
                .store(false, AtomicOrdering::SeqCst);
            return Ok(huma_adapters::AntigravityProtoReconcileReport::default());
        }

        let mut conversation_ids = Vec::with_capacity(targets.len());
        let mut title_hints: HashMap<String, String> = HashMap::new();
        for (conv_id, title) in targets {
            let trimmed_title = title.trim();
            if !trimmed_title.is_empty() {
                title_hints.insert(conv_id.clone(), trimmed_title.to_string());
            }
            conversation_ids.push(conv_id);
        }
        let huma_mirrored_cli_ids = db
            .list_cli_mirrors_from_desktop_antigravity()
            .map_err(|e| e.to_string())?;
        let empty_stub_ids = db
            .list_zero_user_turn_auto_mirror_conv_ids("antigravity")
            .map_err(|e| e.to_string())?;
        let reconcile_input = huma_adapters::AntigravityReconcileInput {
            conversation_ids: &conversation_ids,
            title_hints: &title_hints,
            huma_mirrored_cli_ids: &huma_mirrored_cli_ids,
            empty_stub_ids: &empty_stub_ids,
            skip_if_ls_running,
        };

        let ls_override: Option<bool> = None;

        let (base_dir, report) = if let Some(ref env) = self.env_override {
            let base_dir = env.home_dir.join(".gemini").join("antigravity");
            let cli_dir = resolve_antigravity_cli_dir(env);
            let projects_dir = env.home_dir.join(".gemini").join("config").join("projects");
            let report = huma_adapters::reconcile_antigravity_mirrored_summaries_full_with_options(
                env,
                &base_dir,
                &cli_dir,
                &projects_dir,
                &reconcile_input,
                ls_override,
            )
            .map_err(|e| e.to_string())?;
            (base_dir, report)
        } else if ls_override.is_some() {
            let env = AdapterEnv::current();
            let base_dir = env.home_dir.join(".gemini").join("antigravity");
            let cli_dir = resolve_antigravity_cli_dir(&env);
            let projects_dir = env.home_dir.join(".gemini").join("config").join("projects");
            let report = huma_adapters::reconcile_antigravity_mirrored_summaries_full_with_options(
                &env,
                &base_dir,
                &cli_dir,
                &projects_dir,
                &reconcile_input,
                ls_override,
            )
            .map_err(|e| e.to_string())?;
            (base_dir, report)
        } else {
            let env = AdapterEnv::current();
            let base_dir = env.home_dir.join(".gemini").join("antigravity");
            let report = huma_adapters::reconcile_antigravity_mirrored_summaries_full(&reconcile_input)
                .map_err(|e| e.to_string())?;
            (base_dir, report)
        };

        if report.language_server_running {
            if skip_if_ls_running {
                // Only arm `pending` when an actual repair occurred OR a non-stub mirrored ID is
                // missing from `agyhub_summaries_proto.pb` (never false-positive on idle sync ticks
                // where all previously mirrored sessions are already present in the proto file).
                let empty_stub_set: HashSet<&str> =
                    empty_stub_ids.iter().map(String::as_str).collect();
                let active_ids: Vec<&str> = conversation_ids
                    .iter()
                    .map(String::as_str)
                    .filter(|id| !empty_stub_set.contains(*id))
                    .collect();
                let proto_needs_sync = report.project_ids_repaired > 0
                    || report.cli_clobbers_healed > 0
                    || antigravity_proto_missing_any_ids(&base_dir, &active_ids);
                if proto_needs_sync {
                    self.antigravity_proto_reconcile_pending
                        .store(true, AtomicOrdering::SeqCst);
                }
            }
        } else {
            self.antigravity_proto_reconcile_pending
                .store(false, AtomicOrdering::SeqCst);
        }

        if report.reinjected > 0
            || report.project_ids_repaired > 0
            || report.cli_clobbers_healed > 0
            || report.empty_stubs_quarantined > 0
        {
            let empty_stubs_suffix = if report.empty_stubs_quarantined > 0 {
                format!(" empty_stubs_quarantined={}", report.empty_stubs_quarantined)
            } else {
                String::new()
            };
            crate::sync_service::append_sync_log(
                &self.paths.v2_sync_log_path,
                &format!(
                    "[auto-mirror] reconciled Antigravity summaries: checked={} reinjected={} project_ids_repaired={} cli_clobbers_healed={}{} ls_running={}",
                    report.checked,
                    report.reinjected,
                    report.project_ids_repaired,
                    report.cli_clobbers_healed,
                    empty_stubs_suffix,
                    report.language_server_running
                ),
            );
        }

        Ok(report)
    }

    /// Safely removes ONLY unmodified Huma-owned auto-mirrored conversations for `harness`.
    ///
    /// - Serialized against concurrent mirror passes via the per-harness `auto_mirror_locks` mutex.
    /// - Refuses to modify Desktop `antigravity` files/SQLite/proto while `language_server` runs.
    /// - Preserves any session whose `local_head_bindings` moved to another/`fork-*` head, any
    ///   session where live `export_session` detects a new non-empty `TurnRole::User` turn beyond
    ///   `rec.target_turn_count`, any probe error/panic, and all native non-mirrored user files.
    /// - Strictly isolates `agy-cli` deletions inside `<cli_dir>/` (never `~/.gemini/antigravity/`).
    /// - Never deletes shared multi-session SQLite DBs (`cursor`, `opencode`, `zcode`, `workbuddy`,
    ///   `pi-desktop`, `t3code`).
    pub async fn clear_harness_auto_mirrors(
        &self,
        harness: &str,
    ) -> IpcResult<ClearAutoMirrorReport> {
        let slug = harness.trim();
        if !VALID_HARNESSES.contains(&slug) {
            return Err(IpcError::invalid_input(format!(
                "Unsupported harness \"{slug}\""
            )));
        }
        let target_hid = HarnessId::from_str(slug)
            .map_err(|_| IpcError::invalid_input(format!("Unsupported harness \"{slug}\"")))?;

        let mut report = ClearAutoMirrorReport {
            harness: slug.to_string(),
            removed_count: 0,
            kept_modified_count: 0,
            freed_bytes: 0,
            antigravity_running: false,
        };

        if !self.paths.is_initialized() {
            return Ok(report);
        }

        let harness_lock = self.auto_mirror_lock_for_harness(slug);
        let _harness_guard = harness_lock.lock().await;

        let (db, _, _) = self.open_store()?;
        let records = db
            .list_auto_mirror_records_for_harness(slug)
            .map_err(map_core_err)?;

        if slug == "antigravity" && self.is_antigravity_language_server_running() {
            report.antigravity_running = true;
            report.kept_modified_count = records.len();
            crate::sync_service::append_sync_log(
                &self.paths.v2_sync_log_path,
                &format!(
                    "[auto-mirror] clear harness=antigravity deferred: language_server running (records={})",
                    records.len()
                ),
            );
            return Ok(report);
        }

        if records.is_empty() {
            return Ok(report);
        }

        let env = self.adapter_env();
        let registry = AdapterRegistry::with_all_defaults(env.clone());
        let Some(adapter) = registry.get(target_hid) else {
            report.kept_modified_count = records.len();
            return Ok(report);
        };

        let desktop_agy_dir = env.home_dir.join(".gemini").join("antigravity");
        let desktop_agy_insiders_dir = env.home_dir.join(".gemini").join("antigravity-insiders");
        let cli_dir = resolve_antigravity_cli_dir(&env);
        if slug == "agy-cli"
            && is_path_overlapping_desktop_antigravity(
                &env,
                &cli_dir,
                &desktop_agy_dir,
                &desktop_agy_insiders_dir,
            )
        {
            report.kept_modified_count = records.len();
            crate::sync_service::append_sync_log(
                &self.paths.v2_sync_log_path,
                "[auto-mirror] warning: refusing to clear harness=agy-cli because CLI dir overlaps Desktop antigravity dir",
            );
            return Ok(report);
        }

        let target_ids: HashSet<String> = records
            .iter()
            .map(|r| r.target_conversation_id.trim())
            .filter(|id| is_safe_conv_id_segment(id))
            .map(ToString::to_string)
            .collect();

        let single_file_index = if is_single_file_clear_harness(slug) {
            Some(build_single_file_mirror_index(&env, slug, &target_ids))
        } else {
            None
        };
        let kimi_dir_index = if slug == "kimi" {
            Some(build_kimi_session_dir_index(&env, &target_ids))
        } else {
            None
        };

        let probe_export_opts = ExportOptions {
            env: Some(env.clone()),
            include_tool_results: true,
            include_system_messages: true,
            include_native_mirror: false,
            include_full_transcript: false,
            since_step_index: None,
        };

        let mut kept_conv_ids: HashSet<String> = HashSet::new();
        let mut removed_conv_ids: HashSet<String> = HashSet::new();
        let mut desktop_pruned_by_root: HashMap<PathBuf, Vec<String>> = HashMap::new();
        let mut cli_pruned_ids: Vec<String> = Vec::new();

        for rec in &records {
            let conv_id = rec.target_conversation_id.trim();
            if !is_safe_conv_id_segment(conv_id) {
                report.kept_modified_count += 1;
                continue;
            }
            if kept_conv_ids.contains(conv_id) {
                report.kept_modified_count += 1;
                continue;
            }

            // 1. Protect local continuations / forked heads in `local_head_bindings`.
            match db.find_binding(target_hid, conv_id) {
                Ok(Some(binding)) => {
                    if binding.session_id.to_string() != rec.source_session_id
                        || binding.head_id.as_str() != rec.source_head_id
                        || binding.head_id.as_str().starts_with("fork-")
                    {
                        kept_conv_ids.insert(conv_id.to_string());
                        report.kept_modified_count += 1;
                        continue;
                    }
                }
                Ok(None) => {}
                Err(_) => {
                    kept_conv_ids.insert(conv_id.to_string());
                    report.kept_modified_count += 1;
                    continue;
                }
            }

            // Duplicate record referencing a conversation already safely removed in this pass.
            if removed_conv_ids.contains(conv_id) {
                if self
                    .remove_auto_mirror_db_entries(&db, slug, rec, conv_id)
                    .is_ok()
                {
                    report.removed_count += 1;
                } else {
                    report.kept_modified_count += 1;
                }
                continue;
            }

            // 2. Probe live adapter storage to ensure the user did NOT reply locally.
            let probe_result = std::panic::AssertUnwindSafe(async {
                adapter.export_session(conv_id, &probe_export_opts).await
            })
            .catch_unwind()
            .await;

            match probe_result {
                Ok(Err(huma_adapters::AdapterError::ConversationNotFound { .. })) => {
                    // Already gone from primary store — for Antigravity / `agy-cli`, also clean up
                    // any orphaned `brain/<conv_id>/` or `annotations/<conv_id>.pbtxt` so subsequent
                    // captures cannot re-ingest leftover files once the DB guard is removed.
                    let mut orphan_freed = 0u64;
                    let mut orphan_failed = false;
                    if slug == "antigravity" {
                        for root in [&desktop_agy_dir, &desktop_agy_insiders_dir] {
                            if env.is_tcc_protected(root) || !root.is_dir() {
                                continue;
                            }
                            match remove_antigravity_conv_files_in_root(root, conv_id) {
                                Ok((bytes, had_any)) => {
                                    orphan_freed = orphan_freed.saturating_add(bytes);
                                    if had_any {
                                        desktop_pruned_by_root
                                            .entry(root.clone())
                                            .or_default()
                                            .push(conv_id.to_string());
                                    }
                                }
                                Err(()) => {
                                    orphan_failed = true;
                                    break;
                                }
                            }
                        }
                    } else if slug == "agy-cli" && !env.is_tcc_protected(&cli_dir) && cli_dir.is_dir()
                    {
                        match remove_antigravity_conv_files_in_root(&cli_dir, conv_id) {
                            Ok((bytes, had_any)) => {
                                orphan_freed = orphan_freed.saturating_add(bytes);
                                if had_any {
                                    cli_pruned_ids.push(conv_id.to_string());
                                }
                            }
                            Err(()) => {
                                orphan_failed = true;
                            }
                        }
                    }
                    if orphan_failed {
                        kept_conv_ids.insert(conv_id.to_string());
                        report.kept_modified_count += 1;
                        continue;
                    }
                    if self
                        .remove_auto_mirror_db_entries(&db, slug, rec, conv_id)
                        .is_ok()
                    {
                        removed_conv_ids.insert(conv_id.to_string());
                        report.removed_count += 1;
                        report.freed_bytes = report.freed_bytes.saturating_add(orphan_freed);
                    } else {
                        report.kept_modified_count += 1;
                    }
                    continue;
                }
                Ok(Ok(local_exp)) => {
                    let has_new_user_turn = local_exp
                        .turns
                        .iter()
                        .skip(rec.target_turn_count)
                        .any(|t| matches!(t.role, TurnRole::User) && !t.content.trim().is_empty());
                    if has_new_user_turn {
                        kept_conv_ids.insert(conv_id.to_string());
                        report.kept_modified_count += 1;
                        continue;
                    }
                }
                Ok(Err(_)) | Err(_) => {
                    // Transient lock/IO/parse error or panic -> fail safely and keep.
                    kept_conv_ids.insert(conv_id.to_string());
                    report.kept_modified_count += 1;
                    continue;
                }
            }

            // 3. Remove strictly harness-owned target file(s).
            let freed_opt: Option<u64> = if slug == "antigravity" {
                let roots = [desktop_agy_dir.clone(), desktop_agy_insiders_dir.clone()];
                if has_modified_encrypted_pb_only(&roots, conv_id, rec) {
                    None
                } else {
                    let mut total_freed = 0u64;
                    let mut failed = false;
                    let mut touched_roots: Vec<PathBuf> = Vec::new();
                    for root in &roots {
                        if env.is_tcc_protected(root) || !root.is_dir() {
                            continue;
                        }
                        match remove_antigravity_conv_files_in_root(root, conv_id) {
                            Ok((bytes, had_any)) => {
                                total_freed = total_freed.saturating_add(bytes);
                                if had_any {
                                    touched_roots.push(root.clone());
                                }
                            }
                            Err(()) => {
                                failed = true;
                                break;
                            }
                        }
                    }
                    if failed {
                        None
                    } else {
                        if touched_roots.is_empty() && desktop_agy_dir.is_dir() {
                            touched_roots.push(desktop_agy_dir.clone());
                        }
                        for root in touched_roots {
                            desktop_pruned_by_root
                                .entry(root)
                                .or_default()
                                .push(conv_id.to_string());
                        }
                        Some(total_freed)
                    }
                }
            } else if slug == "agy-cli" {
                let roots = [cli_dir.clone()];
                if env.is_tcc_protected(&cli_dir)
                    || has_modified_encrypted_pb_only(&roots, conv_id, rec)
                {
                    None
                } else if !cli_dir.is_dir() {
                    Some(0)
                } else {
                    match remove_antigravity_conv_files_in_root(&cli_dir, conv_id) {
                        Ok((bytes, _)) => {
                            cli_pruned_ids.push(conv_id.to_string());
                            Some(bytes)
                        }
                        Err(()) => None,
                    }
                }
            } else if let Some(ref index) = single_file_index {
                match index.get(conv_id).map(Vec::as_slice) {
                    Some([(canon_root, target_path)]) => {
                        remove_verified_regular_file(canon_root, target_path)
                    }
                    _ => None,
                }
            } else if let Some(ref index) = kimi_dir_index {
                match index.get(conv_id).map(Vec::as_slice) {
                    Some([(canon_root, session_dir)]) => {
                        remove_verified_kimi_session_dir(canon_root, session_dir)
                    }
                    _ => None,
                }
            } else {
                // Shared multi-session SQLite DB harnesses (`cursor`, `opencode`, `zcode`,
                // `workbuddy`, `pi-desktop`, `t3code`) or handoff-only harnesses: never delete shared DBs.
                None
            };

            let Some(freed) = freed_opt else {
                kept_conv_ids.insert(conv_id.to_string());
                report.kept_modified_count += 1;
                continue;
            };

            // 4. Atomically clean up matching `local_head_bindings` and `auto_mirror_records`.
            if self
                .remove_auto_mirror_db_entries(&db, slug, rec, conv_id)
                .is_ok()
            {
                removed_conv_ids.insert(conv_id.to_string());
                report.removed_count += 1;
                report.freed_bytes = report.freed_bytes.saturating_add(freed);
            } else {
                report.kept_modified_count += 1;
            }
        }

        // Batch-prune removed summary rows & protobuf entries once per Antigravity root.
        if !desktop_pruned_by_root.is_empty() {
            let _reconcile_guard = self
                .antigravity_reconcile_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (root, ids) in desktop_pruned_by_root {
                if let Err(err) = huma_adapters::prune_antigravity_summary_entries(
                    &root,
                    huma_adapters::DESKTOP_SUMMARIES_PROTO_FILENAME,
                    &ids,
                ) {
                    crate::sync_service::append_sync_log(
                        &self.paths.v2_sync_log_path,
                        &format!(
                            "[auto-mirror] warning: failed pruning Antigravity summaries in {}: {err}",
                            root.display()
                        ),
                    );
                }
            }
        }
        if !cli_pruned_ids.is_empty() {
            if let Err(err) = huma_adapters::prune_antigravity_summary_entries(
                &cli_dir,
                huma_adapters::CLI_SUMMARIES_PROTO_FILENAME,
                &cli_pruned_ids,
            ) {
                crate::sync_service::append_sync_log(
                    &self.paths.v2_sync_log_path,
                    &format!(
                        "[auto-mirror] warning: failed pruning agy-cli summaries in {}: {err}",
                        cli_dir.display()
                    ),
                );
            }
        }

        if slug == "antigravity"
            && report.removed_count > 0
            && !self.has_antigravity_mirrored_records()
        {
            self.antigravity_proto_reconcile_pending
                .store(false, AtomicOrdering::SeqCst);
        }

        crate::sync_service::append_sync_log(
            &self.paths.v2_sync_log_path,
            &format!(
                "[auto-mirror] cleared harness={slug}: removed={} kept_modified={} freed_bytes={}",
                report.removed_count, report.kept_modified_count, report.freed_bytes
            ),
        );

        Ok(report)
    }

    fn remove_auto_mirror_db_entries(
        &self,
        db: &V2Database,
        slug: &str,
        rec: &AutoMirrorRecord,
        conv_id: &str,
    ) -> IpcResult<()> {
        let _ingest_guard = self
            .maintenance_lock
            .read()
            .unwrap_or_else(|e| e.into_inner());
        db.with_immediate_tx(|tx| {
            tx.delete_local_head_binding_for_conv(
                slug,
                conv_id,
                &rec.source_session_id,
                &rec.source_head_id,
            )?;
            tx.delete_auto_mirror_record(slug, &rec.source_session_id, &rec.source_head_id)?;
            Ok(())
        })
        .map_err(map_core_err)
    }

    /// Loop-free, non-destructive per-agent auto-mirroring pass.
    ///
    /// - Processes at most `max_per_harness` (default `DEFAULT_AUTO_MIRROR_PER_CYCLE = 25`)
    ///   unmirrored heads per enabled & detected `autoMirror` harness, newest first.
    /// - Uses per-harness locking and orders fast text-native harnesses before binary-mirror
    ///   harnesses (`antigravity`, `agy-cli`).
    /// - Strictly uses `RestoreMode::Native` (NEVER `Handoff`). Harnesses without native
    ///   restore support safely count as `skipped`.
    /// - Isolates every candidate with panic catching + incremental logging to `sync.log` so one
    ///   locked DB or broken session never aborts the pass or sync cycle.
    /// - Protects local user edits: before updating a Huma-owned mirror, probes the local
    ///   agent and skips if the user added newer turns locally.
    pub async fn run_auto_mirror_pass(
        &self,
        target_harness_filter: Option<&str>,
        max_per_harness: usize,
    ) -> IpcResult<AutoMirrorRunReport> {
        self.run_auto_mirror_pass_with_progress(target_harness_filter, max_per_harness, None)
            .await
    }

    /// Same as [`V2Engine::run_auto_mirror_pass`] with an optional live incremental progress
    /// callback invoked with structured [`AutoMirrorProgressEvent`] updates (`active: true` at
    /// pass start & after each candidate, followed by guaranteed `active: false` on finish).
    pub async fn run_auto_mirror_pass_with_progress(
        &self,
        target_harness_filter: Option<&str>,
        max_per_harness: usize,
        on_progress: Option<AutoMirrorProgressCallback>,
    ) -> IpcResult<AutoMirrorRunReport> {
        if !self.paths.is_initialized() {
            return Ok(AutoMirrorRunReport::default());
        }

        let explicit_target = target_harness_filter
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let enabled_auto_mirrors: HashMap<String, AutoMirrorMode> =
            list_auto_mirror_harness_modes(&self.paths)
                .into_iter()
                .collect();
        let mut target_harnesses: Vec<(String, AutoMirrorMode)> = match explicit_target {
            Some(raw) => {
                if !VALID_HARNESSES.contains(&raw) {
                    return Err(IpcError::invalid_input(format!(
                        "Unsupported harness \"{raw}\""
                    )));
                }
                if let Some(&mode) = enabled_auto_mirrors.get(raw) {
                    vec![(raw.to_string(), mode)]
                } else {
                    return Ok(AutoMirrorRunReport {
                        pending_antigravity_restart: self.is_antigravity_proto_reconcile_pending(),
                        ..Default::default()
                    });
                }
            }
            None => enabled_auto_mirrors.into_iter().collect(),
        };

        if target_harnesses.is_empty() {
            return Ok(AutoMirrorRunReport {
                pending_antigravity_restart: self.is_antigravity_proto_reconcile_pending(),
                ..Default::default()
            });
        }

        // Order fast text-native harnesses FIRST, then Desktop `"antigravity"` strictly BEFORE
        // `"agy-cli"` (never alphabetical `agy-cli` first!) so slow remote `.hpak` hydration never
        // delays instant text mirrors and `"agy-cli"` never races ahead of Desktop `"antigravity"`.
        if target_harnesses.len() > 1 {
            target_harnesses.sort_by(|(a, _), (b, _)| {
                auto_mirror_harness_priority(a)
                    .cmp(&auto_mirror_harness_priority(b))
                    .then_with(|| a.cmp(b))
            });
        }

        let (mut db, cas, _clock) = self.open_store()?;
        let local_device_id = self.resolve_device_id();
        let env = self.adapter_env();
        let registry = AdapterRegistry::with_all_defaults(env.clone());
        let device_paths = read_device_paths_map(&self.paths);
        let has_remote = has_configured_default_remote(&self.paths);
        let cap = if max_per_harness == 0 {
            DEFAULT_AUTO_MIRROR_PER_CYCLE
        } else {
            max_per_harness
        };

        let mut report = AutoMirrorRunReport::default();

        for (target_slug, target_mode) in target_harnesses {
            let Ok(target_hid) = HarnessId::from_str(&target_slug) else {
                continue;
            };
            let Some(adapter) = registry.get(target_hid) else {
                continue;
            };

            // Only auto-mirror into harnesses that are actually detected on this machine (in
            // addition to being enabled & having effective mode != Off in config.json).
            let is_detected = match std::panic::AssertUnwindSafe(adapter.detect(&env))
                .catch_unwind()
                .await
            {
                Ok(Ok(det)) => det.detected,
                _ => false,
            };
            if !is_detected {
                if explicit_target.is_some() {
                    crate::sync_service::append_sync_log(
                        &self.paths.v2_sync_log_path,
                        &format!("[auto-mirror] skipping undetected harness={target_slug}"),
                    );
                }
                continue;
            }

            let harness_lock = self.auto_mirror_lock_for_harness(&target_slug);
            let _harness_guard = harness_lock.lock().await;

            let same_family = compatible_same_harnesses(&target_slug);
            let include_cross = target_mode == AutoMirrorMode::CrossAgent
                && supports_cross_agent_mirror(&target_slug);
            let require_native_mirror = requires_native_binary_mirror(&target_slug);

            // Harnesses that only implement Handoff (no native store restore) must NEVER write
            // stray `.md` handoffs or fail a sync cycle — count any eligible heads as skipped.
            if !supports_native_auto_mirror(&target_slug) {
                if let Ok(cands) = db.list_unmirrored_heads_for_target_filtered(
                    &target_slug,
                    same_family,
                    &local_device_id,
                    false,
                    false,
                    cap,
                ) {
                    report.skipped_count += cands.len();
                }
                continue;
            }

            if target_slug == "antigravity" {
                self.notify_antigravity_watch_needed();
            }

            let require_user_turn = !require_native_mirror;
            let candidates = match db.list_unmirrored_heads_for_target_with_options(
                &target_slug,
                same_family,
                &local_device_id,
                include_cross,
                require_native_mirror,
                require_user_turn,
                cap,
            ) {
                Ok(c) => c,
                Err(err) => {
                    report.failed_count += 1;
                    crate::sync_service::append_sync_log(
                        &self.paths.v2_sync_log_path,
                        &format!(
                            "[auto-mirror] warning: failed listing candidates for harness={target_slug}: {err}"
                        ),
                    );
                    continue;
                }
            };

            let total_candidates = candidates.len();
            let mut completed_candidates: usize = 0;
            let mut harness_mirrored: usize = 0;
            let mut progress_guard = if total_candidates > 0 {
                if let Some(ref cb) = on_progress {
                    cb(AutoMirrorProgressEvent {
                        harness: target_slug.clone(),
                        completed: 0,
                        total: total_candidates,
                        mirrored: 0,
                        active: true,
                    });
                }
                Some(AutoMirrorProgressGuard {
                    cb: on_progress.clone(),
                    harness: target_slug.clone(),
                    completed: 0,
                    total: total_candidates,
                    mirrored: 0,
                    finished: false,
                })
            } else {
                None
            };

            let mut seen_source_conv_ids: HashSet<String> = HashSet::new();
            let antigravity_mirrored_ids: HashSet<String> = if target_slug == "agy-cli" {
                db.list_auto_mirror_target_conversation_ids("antigravity")
                    .unwrap_or_default()
                    .into_iter()
                    .collect()
            } else {
                HashSet::new()
            };
            // Lazily construct at most ONE reusable ModeASyncEngine per harness pass so
            // `verified_vault` is cached across all candidates instead of re-fetching vault.json.
            let mut shared_mode_a_engine: Option<(String, huma_storage::mode_a::ModeASyncEngine)> =
                None;

            for cand in candidates {
                let mut skip_before_mirror = false;
                if let (Ok(sid), Ok(hid)) = (
                    SessionId::from_str(&cand.session_id),
                    HeadId::parse(&cand.head_id),
                ) {
                    if let (Ok(Some(head)), Ok(Some(session))) =
                        (db.get_head(sid, &hid), db.get_session(sid))
                    {
                        if let Some(src_conv_id) = resolve_candidate_source_conv_id(&head, &session)
                        {
                            if !seen_source_conv_ids.insert(src_conv_id.clone()) {
                                report.skipped_count += 1;
                                crate::sync_service::append_sync_log(
                                    &self.paths.v2_sync_log_path,
                                    &format!(
                                        "[auto-mirror] skipping duplicate source_conversation_id={src_conv_id} harness={target_slug} session={} head={}",
                                        cand.session_id, cand.head_id
                                    ),
                                );
                                skip_before_mirror = true;
                            }
                        }

                        if !skip_before_mirror
                            && target_slug == "agy-cli"
                            && should_skip_agy_cli_desktop_overlap(
                                &db,
                                &env,
                                &antigravity_mirrored_ids,
                                same_family,
                                &cand,
                                &head,
                                &session,
                            )
                        {
                            report.skipped_count += 1;
                            crate::sync_service::append_sync_log(
                                &self.paths.v2_sync_log_path,
                                &format!(
                                    "[auto-mirror] skipping harness=agy-cli session={} head={} (already present in desktop antigravity)",
                                    cand.session_id, cand.head_id
                                ),
                            );
                            skip_before_mirror = true;
                        }
                    }
                }

                if !skip_before_mirror {
                    let outcome = std::panic::AssertUnwindSafe(self.mirror_single_candidate(
                        &db,
                        &cas,
                        &env,
                        adapter.as_ref(),
                        &target_slug,
                        target_hid,
                        same_family,
                        &device_paths,
                        has_remote,
                        &mut shared_mode_a_engine,
                        &cand,
                    ))
                    .catch_unwind()
                    .await;

                    match outcome {
                        Ok(AutoMirrorCandidateOutcome::Mirrored { target_conv_id }) => {
                            report.mirrored_count += 1;
                            harness_mirrored += 1;
                            *report.by_harness.entry(target_slug.clone()).or_insert(0) += 1;
                            crate::sync_service::append_sync_log(
                                &self.paths.v2_sync_log_path,
                                &format!(
                                    "[auto-mirror] mirrored harness={target_slug} session={} head={} conv={target_conv_id} ({harness_mirrored}/{total_candidates})",
                                    cand.session_id, cand.head_id
                                ),
                            );
                        }
                        Ok(AutoMirrorCandidateOutcome::Skipped) => {
                            report.skipped_count += 1;
                        }
                        Ok(AutoMirrorCandidateOutcome::Failed(reason)) => {
                            report.failed_count += 1;
                            crate::sync_service::append_sync_log(
                                &self.paths.v2_sync_log_path,
                                &format!(
                                    "[auto-mirror] warning: harness={target_slug} session={} head={} failed: {reason}",
                                    cand.session_id, cand.head_id
                                ),
                            );
                        }
                        Err(panic_payload) => {
                            shared_mode_a_engine = None;
                            report.failed_count += 1;
                            let panic_msg =
                                crate::sync_service::format_panic_payload(panic_payload.as_ref());
                            crate::sync_service::append_sync_log(
                                &self.paths.v2_sync_log_path,
                                &format!(
                                    "[auto-mirror] warning: harness={target_slug} session={} head={} panicked: {panic_msg}",
                                    cand.session_id, cand.head_id
                                ),
                            );
                            // Defensive DB health recovery after panic
                            let db_healthy =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    let _ = db.with_raw_connection(|_| Ok(()));
                                    let _ = db.count_sessions(None);
                                }))
                                .is_ok();
                            if !db_healthy {
                                *self.db_slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
                                if let Ok((fresh_db, _, _)) = self.open_store() {
                                    db = fresh_db;
                                }
                            }
                        }
                    }
                }

                completed_candidates += 1;
                if let Some(ref mut guard) = progress_guard {
                    guard.completed = completed_candidates;
                    guard.mirrored = harness_mirrored;
                }
                if let Some(ref cb) = on_progress {
                    cb(AutoMirrorProgressEvent {
                        harness: target_slug.clone(),
                        completed: completed_candidates,
                        total: total_candidates,
                        mirrored: harness_mirrored,
                        active: true,
                    });
                }
            }

            // Reconcile Antigravity `conversation_summaries.db` project_ids & `agyhub_summaries_proto.pb`
            // right after an Antigravity pass (skipping proto rewrite if `language_server` is running
            // and flagging pending reconciliation for the LS-exit watcher), BEFORE emitting the final
            // `active: false` progress event so frontend refresh immediately sees `pendingAntigravityRestart`.
            if target_slug == "antigravity" {
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.reconcile_antigravity_mirrors(true)
                })) {
                    Ok(Ok(rep)) => {
                        if rep.language_server_running && harness_mirrored > 0 {
                            self.mark_antigravity_proto_reconcile_pending();
                        }
                    }
                    Ok(Err(err)) => {
                        crate::sync_service::append_sync_log(
                            &self.paths.v2_sync_log_path,
                            &format!(
                                "[auto-mirror] warning: Antigravity summary reconciliation failed: {err}"
                            ),
                        );
                    }
                    Err(panic_payload) => {
                        let panic_msg =
                            crate::sync_service::format_panic_payload(panic_payload.as_ref());
                        crate::sync_service::append_sync_log(
                            &self.paths.v2_sync_log_path,
                            &format!(
                                "[auto-mirror] warning: Antigravity summary reconciliation panicked: {panic_msg}"
                            ),
                        );
                    }
                }
            }

            if let Some(guard) = progress_guard.take() {
                guard.finish();
            }
        }

        report.pending_antigravity_restart = self.is_antigravity_proto_reconcile_pending();
        Ok(report)
    }

    #[allow(clippy::too_many_arguments)]
    async fn mirror_single_candidate(
        &self,
        db: &V2Database,
        cas: &LocalCasStore,
        env: &AdapterEnv,
        adapter: &dyn huma_adapters::HarnessAdapter,
        target_slug: &str,
        target_hid: HarnessId,
        same_family: &[&str],
        device_paths: &HashMap<String, Vec<String>>,
        has_remote: bool,
        shared_mode_a_engine: &mut Option<(String, huma_storage::mode_a::ModeASyncEngine)>,
        cand: &AutoMirrorCandidate,
    ) -> AutoMirrorCandidateOutcome {
        let Ok(sid) = SessionId::from_str(&cand.session_id) else {
            return AutoMirrorCandidateOutcome::Skipped;
        };
        let Ok(hid) = HeadId::parse(&cand.head_id) else {
            return AutoMirrorCandidateOutcome::Skipped;
        };

        let head = match db.get_head(sid, &hid) {
            Ok(Some(h)) => h,
            Ok(None) => return AutoMirrorCandidateOutcome::Skipped,
            Err(e) => return AutoMirrorCandidateOutcome::Failed(format!("get_head: {e}")),
        };
        let session = match db.get_session(sid) {
            Ok(Some(s)) => s,
            Ok(None) => return AutoMirrorCandidateOutcome::Skipped,
            Err(e) => return AutoMirrorCandidateOutcome::Failed(format!("get_session: {e}")),
        };

        let needs_binary_mirror = requires_native_binary_mirror(target_slug);

        // Same-family binary mirrors (Antigravity / Agy-CLI): require native `.db`/`.pb` mirror
        // artifacts and hydrate them lazily from the default remote on demand using a single
        // shared ModeASyncEngine per harness pass.
        if needs_binary_mirror {
            if head.native_mirror_redacted || !head.has_native_mirror {
                return AutoMirrorCandidateOutcome::Skipped;
            }
            let missing_chunks = count_missing_local_chunks(db, cas, &head).unwrap_or(0);
            if missing_chunks == 0 {
                if !head.native_mirror_hydrated {
                    let mut updated = head.clone();
                    updated.native_mirror_hydrated = true;
                    let _ = db.upsert_head(&updated);
                }
            } else {
                if !has_remote {
                    return AutoMirrorCandidateOutcome::Skipped;
                }
                if shared_mode_a_engine.is_none() {
                    match crate::remotes::build_mode_a_engine(&self.paths, None).await {
                        Ok((rname, eng, _mode)) => {
                            *shared_mode_a_engine = Some((rname, eng));
                        }
                        Err(err) => {
                            return AutoMirrorCandidateOutcome::Failed(format!(
                                "build_mode_a_engine: {}",
                                crate::sync_service::format_ipc_error_readable(&err)
                            ));
                        }
                    }
                }
                if let Some((ref resolved_name, ref sync_engine)) = shared_mode_a_engine.as_ref() {
                    match self
                        .hydrate_head_with_engine(db, cas, resolved_name, sync_engine, &head)
                        .await
                    {
                        Ok(hres) if hres.hydrated => {}
                        Ok(_) => return AutoMirrorCandidateOutcome::Skipped,
                        Err(err) => {
                            return AutoMirrorCandidateOutcome::Failed(format!(
                                "hydrate_head: {}",
                                crate::sync_service::format_ipc_error_readable(&err)
                            ));
                        }
                    }
                }
            }
        }

        // Hydrate snapshot from local SQLite + CAS inside a panic-safe synchronous boundary
        let snapshot = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let hydrated = hydrate_head_snapshot_with_options(
                db,
                cas,
                sid,
                &hid,
                HydrateOptions {
                    allow_unhydrated_chunks: true,
                },
            )
            .map_err(|e| format!("hydrate_head_snapshot: {e}"))?;

            // Strip historical `usage` on auto-mirrored native copies so external token counters
            // (e.g. Magpie, ccusage) do not count mirrored turns multiple times across harnesses.
            let mut bridge_opts = HydrateBridgeOptions::default().with_strip_usage(true);
            if matches!(target_hid, HarnessId::Pi | HarnessId::PiDesktop) {
                if let Ok(heads) = db.list_heads(sid) {
                    if heads.len() > 1 {
                        let mut extra = Vec::new();
                        for sibling in &heads {
                            if sibling.head_id == hid {
                                continue;
                            }
                            if let Ok(sib_hydrated) = hydrate_head_snapshot_with_options(
                                db,
                                cas,
                                sid,
                                &sibling.head_id,
                                HydrateOptions {
                                    allow_unhydrated_chunks: true,
                                },
                            ) {
                                extra.push(sib_hydrated);
                            }
                        }
                        bridge_opts = bridge_opts.with_additional_heads(extra);
                    }
                }
            }

            hydrated_head_data_to_snapshot_with_options(hydrated, bridge_opts)
                .map_err(|e| format!("prepare snapshot: {e}"))
        })) {
            Ok(Ok(snap)) => snap,
            Ok(Err(msg)) => return AutoMirrorCandidateOutcome::Failed(msg),
            Err(panic_payload) => {
                return AutoMirrorCandidateOutcome::Failed(format!(
                    "prepare snapshot panicked: {}",
                    crate::sync_service::format_panic_payload(panic_payload.as_ref())
                ));
            }
        };

        if needs_binary_mirror {
            use huma_adapters::tier1::antigravity::native_mirror::{
                AGY_CLI_NATIVE_DB_KEY, AGY_CLI_NATIVE_PB_KEY, ANTIGRAVITY_NATIVE_DB_KEY,
                ANTIGRAVITY_NATIVE_PB_KEY,
            };
            let db_priority = if target_slug == "agy-cli" {
                [AGY_CLI_NATIVE_DB_KEY, ANTIGRAVITY_NATIVE_DB_KEY]
            } else {
                [ANTIGRAVITY_NATIVE_DB_KEY, AGY_CLI_NATIVE_DB_KEY]
            };
            let db_artifact = db_priority
                .iter()
                .find_map(|key| {
                    snapshot.artifacts.iter().find(|a| {
                        a.artifact_kind == ArtifactKind::NativeMirror
                            && !a.bytes.is_empty()
                            && a.relative_path == *key
                    })
                })
                .or_else(|| {
                    snapshot.artifacts.iter().find(|a| {
                        a.artifact_kind == ArtifactKind::NativeMirror
                            && !a.bytes.is_empty()
                            && a.relative_path.ends_with(".db")
                    })
                });
            let has_pb_artifact = snapshot.artifacts.iter().any(|a| {
                a.artifact_kind == ArtifactKind::NativeMirror
                    && !a.bytes.is_empty()
                    && (a.relative_path == ANTIGRAVITY_NATIVE_PB_KEY
                        || a.relative_path == AGY_CLI_NATIVE_PB_KEY
                        || (a.relative_path.ends_with(".pb")
                            && !a.relative_path.ends_with("raw_summary.pb")))
            });
            if db_artifact.is_none() && !has_pb_artifact {
                return AutoMirrorCandidateOutcome::Skipped;
            }
            // Skip writing empty 0-step SQLite `.db` stubs; encrypted `.pb` mirrors are NEVER skipped.
            if let Some(db_art) = db_artifact {
                if huma_adapters::read_antigravity_sqlite_step_count_from_bytes(&db_art.bytes)
                    == Some(0)
                {
                    crate::sync_service::append_sync_log(
                        &self.paths.v2_sync_log_path,
                        &format!(
                            "[auto-mirror] skipping 0-step empty .db stub harness={target_slug} session={} head={}",
                            cand.session_id, cand.head_id
                        ),
                    );
                    return AutoMirrorCandidateOutcome::Skipped;
                }
            }
        } else {
            // Text-to-native synthesis requires at least one non-empty `TurnRole::User` turn so
            // assistant-only / tool-only swarm workers, subagent shells, and empty rollouts are
            // never cloned into Pi, Claude Code, or Codex with generic placeholder titles.
            let has_user_turn = snapshot
                .turns
                .iter()
                .any(|t| matches!(t.role, TurnRole::User) && !t.content.trim().is_empty());
            if !has_user_turn {
                return AutoMirrorCandidateOutcome::Skipped;
            }
        }

        let probe_export_opts = ExportOptions {
            env: Some(env.clone()),
            include_tool_results: true,
            include_system_messages: true,
            include_native_mirror: false,
            include_full_transcript: false,
            since_step_index: None,
        };

        // Overwrite safety & destination conversation ID resolution
        let (target_conv_id, overwrite_existing) =
            if let Some(ref existing_cid) = cand.existing_target_conversation_id {
                // 1. If local_head_bindings was already rebound to a forked continuation head,
                //    the user continued this conversation locally -> NEVER overwrite!
                if let Ok(Some(b)) = db.find_binding(target_hid, existing_cid) {
                    if b.session_id != sid || b.head_id != hid {
                        return AutoMirrorCandidateOutcome::Skipped;
                    }
                }
                // 2. Probe live agent storage exhaustively to prove the user did NOT edit locally.
                //    ONLY allow `force = true` when the probe explicitly confirms unmodified content,
                //    or `force = false` when the file was deleted (`ConversationNotFound`).
                //    Any transient lock/I/O/parse error or panic MUST fail safely and NEVER fall
                //    through to `force = true`!
                let prev_turns = cand.existing_target_turn_count.unwrap_or(0);
                let probe_result = std::panic::AssertUnwindSafe(async {
                    adapter.export_session(existing_cid, &probe_export_opts).await
                })
                .catch_unwind()
                .await;

                match probe_result {
                    Ok(Ok(local_exp)) => {
                        if local_exp.turns.len() > prev_turns {
                            crate::sync_service::append_sync_log(
                                &self.paths.v2_sync_log_path,
                                &format!(
                                    "[auto-mirror] skipping overwrite for harness={target_slug} conv={existing_cid} (local user edits detected: {} > {})",
                                    local_exp.turns.len(),
                                    prev_turns
                                ),
                            );
                            return AutoMirrorCandidateOutcome::Skipped;
                        }
                        // For binary-mirror-only harnesses (`antigravity` / `agy-cli`) whose
                        // plaintext turn count stays 0 (e.g. encrypted `.pb` conversation),
                        // also verify the local conversation file mtime has not advanced beyond
                        // our recorded mirror watermark.
                        if needs_binary_mirror && prev_turns == 0 {
                            let stored_mtime = db
                                .get_auto_mirror_record_for_session_head(
                                    target_slug,
                                    &cand.session_id,
                                    &cand.head_id,
                                )
                                .ok()
                                .flatten()
                                .and_then(|r| r.target_file_mtime_ms);
                            if let (Some(prev_ms), Some(cur_ms)) = (
                                stored_mtime,
                                binary_mirror_local_mtime_ms(env, target_hid, existing_cid),
                            ) {
                                if cur_ms > prev_ms {
                                    crate::sync_service::append_sync_log(
                                        &self.paths.v2_sync_log_path,
                                        &format!(
                                            "[auto-mirror] skipping overwrite for binary mirror harness={target_slug} conv={existing_cid} (local file modified: mtime {} > {})",
                                            cur_ms, prev_ms
                                        ),
                                    );
                                    return AutoMirrorCandidateOutcome::Skipped;
                                }
                            }
                        }
                        (existing_cid.clone(), true)
                    }
                    Ok(Err(huma_adapters::AdapterError::ConversationNotFound { .. })) => {
                        // Local mirrored file was deleted -> safe to recreate without force.
                        (existing_cid.clone(), false)
                    }
                    Ok(Err(err)) => {
                        return AutoMirrorCandidateOutcome::Failed(format!(
                            "overwrite safety probe failed (refusing overwrite): {err}"
                        ));
                    }
                    Err(panic_payload) => {
                        return AutoMirrorCandidateOutcome::Failed(format!(
                            "overwrite safety probe panicked (refusing overwrite): {}",
                            crate::sync_service::format_panic_payload(panic_payload.as_ref())
                        ));
                    }
                }
            } else {
                let is_same_family = same_family.contains(&cand.source_harness.as_str());
                match derive_auto_mirror_conv_id(db, target_hid, &head, is_same_family) {
                    Ok(cid) => (cid, false),
                    Err(e) => {
                        return AutoMirrorCandidateOutcome::Failed(format!(
                            "derive target conv id: {}",
                            e.message
                        ));
                    }
                }
            };

        let target_project_path = device_paths
            .get(session.project_id.as_str())
            .and_then(|v| v.first())
            .map(PathBuf::from)
            .or_else(|| {
                extract_session_metadata(&snapshot).and_then(|meta| {
                    meta.workspace_paths
                        .into_iter()
                        .map(PathBuf::from)
                        .find(|p| !env.is_tcc_protected(p) && p.is_dir())
                })
            });

        let restore_opts = RestoreOptions {
            env: Some(env.clone()),
            target_project_path,
            target_conversation_id: Some(target_conv_id.clone()),
            mode: RestoreMode::Native,
            model: None,
            out_dir: None,
            dry_run: false,
            force: overwrite_existing,
        };

        let result = match std::panic::AssertUnwindSafe(
            adapter.restore_head(&snapshot, &restore_opts),
        )
        .catch_unwind()
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                let err_str = err.to_string();
                if !overwrite_existing && err_str.to_ascii_lowercase().contains("already exists") {
                    crate::sync_service::append_sync_log(
                        &self.paths.v2_sync_log_path,
                        &format!(
                            "[auto-mirror] skipping harness={target_slug} conv={target_conv_id} (destination already exists)"
                        ),
                    );
                    return AutoMirrorCandidateOutcome::Skipped;
                }
                return AutoMirrorCandidateOutcome::Failed(format!("restore_head: {err_str}"));
            }
            Err(panic_payload) => {
                return AutoMirrorCandidateOutcome::Failed(format!(
                    "restore_head panicked: {}",
                    crate::sync_service::format_panic_payload(panic_payload.as_ref())
                ));
            }
        };

        // Never accept a fallback Handoff result inside auto-mirror
        if result.mode != RestoreMode::Native {
            return AutoMirrorCandidateOutcome::Skipped;
        }

        let final_conv_id = result.conversation_id.unwrap_or(target_conv_id);
        let target_file_mtime_ms = result.native_path.as_deref().and_then(file_mtime_ms);

        // Measure the exact exported turn count on disk so our ingest echo-loop guard matches
        // 1-for-1 (even when an adapter filters out system/tool-only turns during synthesis).
        let target_turn_count = match std::panic::AssertUnwindSafe(
            adapter.export_session(&final_conv_id, &probe_export_opts),
        )
        .catch_unwind()
        .await
        {
            Ok(Ok(exp)) => exp.turns.len(),
            _ => snapshot.turns.len(),
        };

        let persist_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ingest_guard = self
                .maintenance_lock
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let now = now_iso_string();
            let rec = AutoMirrorRecord {
                target_harness: target_slug.to_string(),
                source_head_id: hid.as_str().to_string(),
                source_session_id: sid.to_string(),
                source_snapshot_hash: cand.snapshot_hash.clone(),
                target_conversation_id: final_conv_id.clone(),
                target_file_mtime_ms,
                target_turn_count,
                mirrored_at: now.clone(),
            };
            db.upsert_auto_mirror_record(&rec)
                .map_err(|e| format!("upsert_auto_mirror_record: {e}"))?;
            db.upsert_binding(&LocalHeadBinding {
                harness: target_hid,
                source_conversation_id: final_conv_id.clone(),
                session_id: sid,
                head_id: hid.clone(),
                bound_project_id: session.project_id.clone(),
                last_ingested_mtime_ms: target_file_mtime_ms,
                last_ingested_turn_cnt: target_turn_count as u64,
                bound_at: now,
            })
            .map_err(|e| format!("upsert_binding: {e}"))?;
            Ok::<String, String>(final_conv_id)
        }));

        match persist_res {
            Ok(Ok(target_conv_id)) => AutoMirrorCandidateOutcome::Mirrored { target_conv_id },
            Ok(Err(msg)) => AutoMirrorCandidateOutcome::Failed(msg),
            Err(panic_payload) => AutoMirrorCandidateOutcome::Failed(format!(
                "persist mirror record panicked: {}",
                crate::sync_service::format_panic_payload(panic_payload.as_ref())
            )),
        }
    }

    // -----------------------------------------------------------------------
    // Pure-Rust v2 Timeline, Checkpoint, Fork & Diff (replacing git.rs)
    // -----------------------------------------------------------------------

    /// Maps v2 heads & checkpoints into `GitRefsResponse` without spawning `git`.
    pub fn list_refs(&self) -> IpcResult<GitRefsResponse> {
        let (db, _cas, _clock) = self.open_store()?;
        let config = load_config(&self.paths)?;
        let default_branch = config
            .get("defaultBranch")
            .and_then(Value::as_str)
            .unwrap_or("main")
            .to_string();
        let default_remote = config
            .get("defaultRemote")
            .and_then(Value::as_str)
            .map(ToString::to_string);

        let head_commit = latest_snapshot_hash(&db);
        let pending_count = match default_remote.as_deref() {
            Some(r) => db
                .count_pending_outbox(r)
                .map(|(events, _sessions)| events)
                .unwrap_or(0),
            None => 0,
        };

        let mut local_branches = Vec::new();
        let mut checkpoints = Vec::new();

        let mut seen_heads = HashSet::new();

        // Main logical timeline branch
        if let Some(ref hc) = head_commit {
            seen_heads.insert(default_branch.clone());
            local_branches.push(LocalBranchRef {
                name: default_branch.clone(),
                is_current: true,
                commit_sha: hc.clone(),
                short_sha: hc.chars().take(7).collect(),
                subject: "Latest v2 snapshot".to_string(),
                committed_at: now_iso_string(),
                is_device_branch: false,
                upstream: default_remote.as_ref().map(|r| format!("{r}/v2")),
                ahead: Some(pending_count),
                behind: Some(0),
            });
        }

        // Expose active heads as branch refs for HistoryView navigation
        let sessions = db
            .list_sessions(&SessionListFilter {
                include_archived: false,
                limit: 200,
                ..Default::default()
            })
            .map_err(map_core_err)?;
        let heads_by_session = db.list_all_heads_grouped().unwrap_or_default();

        for item in sessions {
            let heads: &[SessionHead] = heads_by_session
                .get(&item.session.session_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            for head in heads {
                let name = head.head_id.as_str().to_string();
                if !seen_heads.insert(name.clone()) {
                    continue;
                }
                let sha = head
                    .head_snapshot_hash
                    .as_ref()
                    .map(|h| h.as_str().to_string())
                    .unwrap_or_default();
                let short_sha: String = sha.chars().take(7).collect();
                local_branches.push(LocalBranchRef {
                    name,
                    is_current: false,
                    commit_sha: sha,
                    short_sha,
                    subject: format!("{} ({})", item.session.title, head.harness.as_str()),
                    committed_at: head
                        .last_turn_at
                        .clone()
                        .unwrap_or_else(|| hlc_to_iso(head.updated_hlc)),
                    is_device_branch: true,
                    upstream: None,
                    ahead: None,
                    behind: None,
                });

                // Collect explicit checkpoints on this head
                if let Ok(snaps) = db.list_snapshots_for_head(item.session.session_id, &head.head_id, 50)
                {
                    for snap in snaps {
                        if snap.snapshot_kind == SnapshotKind::Checkpoint {
                            let cp_name = snap
                                .checkpoint_name
                                .clone()
                                .unwrap_or_else(|| snap.snapshot_hash.as_str()[..8].to_string());
                            let sha = snap.snapshot_hash.as_str().to_string();
                            checkpoints.push(CheckpointRef {
                                name: cp_name.clone(),
                                tag_name: format!("checkpoint/{cp_name}"),
                                short_sha: sha.chars().take(7).collect(),
                                commit_sha: sha,
                                subject: format!("Checkpoint {cp_name} ({})", item.session.title),
                                created_at: snap.created_at,
                            });
                        }
                    }
                }
            }
        }

        checkpoints.sort_by(|a, b| b.created_at.cmp(&a.created_at));

        Ok(GitRefsResponse {
            head_branch: Some(default_branch),
            head_commit,
            is_clean: pending_count == 0,
            local_branches,
            remote_branches: Vec::new(),
            checkpoints,
        })
    }

    /// Queries HLC-ordered v2 snapshots into `GitLogResponse` without spawning `git`.
    pub fn list_log(
        &self,
        limit: usize,
        skip: usize,
        ref_name: Option<&str>,
        project_fingerprint: Option<&str>,
        search: Option<&str>,
    ) -> IpcResult<GitLogResponse> {
        let (db, _cas, _clock) = self.open_store()?;
        let effective_limit = limit.clamp(1, 500);
        let search_lower = search
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        let ref_filter = ref_name
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "all" && *s != "main");
        let fp_filter = project_fingerprint
            .map(str::trim)
            .filter(|s| !s.is_empty());

        struct SnapshotLogRow {
            sha: String,
            head_id: String,
            parent_sha: Option<String>,
            kind: String,
            cp_name: Option<String>,
            created_at: String,
            project_id: String,
            display_slug: String,
            title: String,
            device: String,
            harness: String,
        }

        let rows: Vec<SnapshotLogRow> = db
            .with_read_connection(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT sn.snapshot_hash, sn.head_id, sn.parent_snapshot_hash,
                            sn.snapshot_kind, sn.checkpoint_name, sn.created_at,
                            s.project_id, s.display_slug, s.title, h.owner_device_id, h.harness
                     FROM snapshots sn
                     JOIN sessions s ON s.session_id = sn.session_id
                     LEFT JOIN session_heads h
                       ON h.session_id = sn.session_id AND h.head_id = sn.head_id
                     ORDER BY sn.hlc DESC
                     LIMIT 2000",
                )?;
                let mut q = stmt.query([])?;
                let mut out = Vec::new();
                while let Some(r) = q.next()? {
                    out.push(SnapshotLogRow {
                        sha: r.get(0)?,
                        head_id: r.get(1)?,
                        parent_sha: r.get(2)?,
                        kind: r.get(3)?,
                        cp_name: r.get(4)?,
                        created_at: r.get(5)?,
                        project_id: r.get(6)?,
                        display_slug: r.get(7)?,
                        title: r.get(8)?,
                        device: r
                            .get::<_, Option<String>>(9)?
                            .unwrap_or_else(|| "local-device".to_string()),
                        harness: r
                            .get::<_, Option<String>>(10)?
                            .unwrap_or_else(|| "manual".to_string()),
                    });
                }
                Ok(out)
            })
            .map_err(map_core_err)?;

        let mut filtered = Vec::new();
        for SnapshotLogRow {
            sha,
            head_id,
            parent_sha,
            kind,
            cp_name,
            created_at,
            project_id,
            display_slug,
            title,
            device,
            harness,
        } in rows
        {
            if let Some(fp) = fp_filter {
                if project_id != fp {
                    continue;
                }
            }
            if let Some(rf) = ref_filter {
                let cp_matches = cp_name
                    .as_deref()
                    .is_some_and(|c| c == rf || format!("checkpoint/{c}") == rf);
                if head_id != rf && !cp_matches {
                    continue;
                }
            }
            let short_sha: String = sha.chars().take(7).collect();
            let subject = match (&cp_name, kind.as_str()) {
                (Some(cp), _) => format!("Checkpoint {cp}: {title}"),
                (None, "synthesize") => format!("Synthesize heads: {title}"),
                (None, "fork") => format!("Fork head ({harness}): {title}"),
                _ => format!("Snapshot ({harness}): {title}"),
            };
            if let Some(ref needle) = search_lower {
                let hay = format!(
                    "{subject} {sha} {short_sha} {device} {harness} {project_id} {display_slug} {head_id}"
                )
                .to_ascii_lowercase();
                if !hay.contains(needle) {
                    continue;
                }
            }

            let mut trailers = HashMap::new();
            trailers.insert("Huma-Device".to_string(), device.clone());
            trailers.insert("Huma-Harness".to_string(), harness.clone());
            trailers.insert("Huma-Head".to_string(), head_id.clone());
            trailers.insert("Huma-Project".to_string(), project_id.clone());

            let checkpoints_vec = cp_name
                .into_iter()
                .map(|c| format!("checkpoint/{c}"))
                .collect::<Vec<_>>();
            let mut refs = vec![head_id.clone()];
            refs.extend(checkpoints_vec.iter().cloned());

            filtered.push(GitLogEntry {
                sha,
                short_sha,
                parents: parent_sha.into_iter().collect(),
                refs,
                branches: vec![head_id],
                checkpoints: checkpoints_vec,
                author_name: device.clone(),
                author_email: format!("{device}@huma.local"),
                authored_at: created_at,
                subject,
                body: String::new(),
                trailers,
                projects_touched: vec![project_id],
                sessions_touched: vec![display_slug],
                files_count: 1,
                insertions: 0,
                deletions: 0,
            });
        }

        let total = filtered.len();
        let has_more = skip.saturating_add(effective_limit) < total;
        let entries = filtered
            .into_iter()
            .skip(skip)
            .take(effective_limit)
            .collect();

        Ok(GitLogResponse { entries, has_more })
    }

    /// Inspects a single v2 snapshot by SHA (full or short prefix) without spawning `git`.
    pub fn commit_detail(
        &self,
        sha: &str,
        include_semantic_diff: bool,
    ) -> IpcResult<GitCommitDetailResponse> {
        let (db, _cas, _clock) = self.open_store()?;
        let snap = resolve_snapshot_by_prefix(&db, sha)?;
        let session = db
            .get_session(snap.session_id)
            .map_err(map_core_err)?
            .ok_or_else(|| IpcError::not_found(format!("Session not found for snapshot {sha}")))?;
        let head = db
            .get_head(snap.session_id, &snap.head_id)
            .map_err(map_core_err)?
            .ok_or_else(|| IpcError::not_found(format!("Head not found for snapshot {sha}")))?;

        let commit = snapshot_to_log_entry(&snap, &session, &head);
        let files: Vec<CommitFileStat> = snap
            .artifacts
            .iter()
            .map(|a| CommitFileStat {
                status: "M".to_string(),
                path: format!(
                    "projects/{}/sessions/{}/artifacts/{}",
                    session.project_id.as_str(),
                    session.display_slug,
                    a.relative_path
                ),
                old_path: None,
                insertions: 0,
                deletions: 0,
                binary: a.artifact_kind == ArtifactKind::NativeMirror,
            })
            .collect();

        let semantic_diff = if include_semantic_diff {
            let parent_ref = snap
                .parent_snapshot_hash
                .as_ref()
                .map(|h| h.as_str().to_string());
            self.diff(
                parent_ref.as_deref(),
                Some(snap.snapshot_hash.as_str()),
                Some(session.project_id.as_str()),
            )
            .ok()
        } else {
            None
        };

        Ok(GitCommitDetailResponse {
            commit,
            files,
            raw_diff: String::new(),
            semantic_diff,
        })
    }

    /// Computes a semantic diff between two v2 snapshots directly from SQLite.
    pub fn diff(
        &self,
        ref_a: Option<&str>,
        ref_b: Option<&str>,
        project_fingerprint: Option<&str>,
    ) -> IpcResult<Value> {
        let (db, _cas, _clock) = self.open_store()?;
        let snap_b = match ref_b.map(str::trim).filter(|s| !s.is_empty() && *s != "HEAD") {
            Some(r) => Some(resolve_snapshot_by_prefix(&db, r)?),
            None => latest_snapshot_hash(&db)
                .and_then(|h| ContentHash::parse(&h).ok())
                .and_then(|ch| db.get_snapshot(&ch).ok().flatten()),
        };

        let Some(after) = snap_b else {
            return Ok(json!({
                "refA": ref_a.unwrap_or(""),
                "refB": ref_b.unwrap_or("HEAD"),
                "mergeBase": Value::Null,
                "hasChanges": false,
                "totalFilesChanged": 0,
                "projects": [],
                "otherFiles": [],
                "rawDiff": "",
            }));
        };

        let before = match ref_a.map(str::trim).filter(|s| !s.is_empty()) {
            Some(r) => resolve_snapshot_by_prefix(&db, r).ok(),
            None => after
                .parent_snapshot_hash
                .as_ref()
                .and_then(|h| db.get_snapshot(h).ok().flatten()),
        };

        let session = db.get_session(after.session_id).ok().flatten();
        let proj_fp = session
            .as_ref()
            .map(|s| s.project_id.as_str().to_string())
            .or_else(|| project_fingerprint.map(ToString::to_string))
            .unwrap_or_else(|| "_global".to_string());
        let slug = session
            .as_ref()
            .map(|s| s.display_slug.clone())
            .unwrap_or_else(|| after.session_id.to_string());

        let before_arts: HashMap<&str, u64> = before
            .as_ref()
            .map(|b| {
                b.artifacts
                    .iter()
                    .map(|a| (a.relative_path.as_str(), a.size_bytes))
                    .collect()
            })
            .unwrap_or_default();

        let mut artifact_diffs = Vec::new();
        for art in &after.artifacts {
            let prev_size = before_arts.get(art.relative_path.as_str()).copied();
            let kind = match prev_size {
                None => "added",
                Some(sz) if sz != art.size_bytes => "modified",
                _ => continue,
            };
            artifact_diffs.push(json!({
                "kind": kind,
                "projectFingerprint": proj_fp,
                "sessionSlug": slug,
                "artifactName": art.relative_path,
                "path": format!("projects/{proj_fp}/sessions/{slug}/artifacts/{}", art.relative_path),
                "isBlobPointer": art.artifact_kind == ArtifactKind::NativeMirror,
                "beforeSizeBytes": prev_size,
                "afterSizeBytes": art.size_bytes,
            }));
        }

        let has_changes = !artifact_diffs.is_empty()
            || before.as_ref().map(|b| &b.tip_turn_hash) != Some(&after.tip_turn_hash);

        Ok(json!({
            "refA": before.as_ref().map(|b| b.snapshot_hash.as_str()).unwrap_or(""),
            "refB": after.snapshot_hash.as_str(),
            "mergeBase": before.as_ref().map(|b| b.snapshot_hash.as_str()),
            "hasChanges": has_changes,
            "totalFilesChanged": artifact_diffs.len(),
            "projects": [{
                "fingerprint": proj_fp,
                "kind": if before.is_some() { "modified" } else { "added" },
                "metaBefore": Value::Null,
                "metaAfter": Value::Null,
                "sessions": [{
                    "projectFingerprint": proj_fp,
                    "sessionSlug": slug,
                    "kind": if before.is_some() { "modified" } else { "added" },
                    "title": session.as_ref().map(|s| s.title.as_str()).unwrap_or(&slug),
                    "metaBefore": Value::Null,
                    "metaAfter": Value::Null,
                    "metaChanges": [],
                    "turns": [],
                    "artifacts": artifact_diffs,
                    "contextChanged": false,
                    "contextDiff": Value::Null,
                    "mergesAdded": [],
                }]
            }],
            "otherFiles": [],
            "rawDiff": "",
        }))
    }

    /// Creates an explicit v2 checkpoint (`SnapshotKind::Checkpoint`) without spawning `git`.
    pub async fn create_checkpoint(
        &self,
        name: Option<&str>,
        message: Option<&str>,
        project_fingerprint: Option<&str>,
        session_slug: Option<&str>,
    ) -> IpcResult<Value> {
        let cp_name = name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("cp-{}", Utc::now().format("%Y%m%d-%H%M%S")));

        let batch = self
            .ingest_sessions(IngestSessionsParams {
                message: message.map(ToString::to_string),
                all: session_slug.is_none(),
                project_fingerprint: project_fingerprint.map(ToString::to_string),
                session_slug: session_slug.map(ToString::to_string),
                harness: None,
                include_full_transcript: false,
                include_native_mirror: true,
                snapshot_kind: Some(SnapshotKind::Checkpoint),
                checkpoint_name: Some(cp_name.clone()),
                force: true,
            })
            .await?;

        let commit_sha = if let Some(sha) = batch.latest_snapshot_hash {
            Some(sha)
        } else {
            // If no live session was matched, create a checkpoint snapshot on the latest tracked head
            let _ingest_guard = self
                .maintenance_lock
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let (db, cas, clock) = self.open_store()?;
            create_checkpoint_on_latest_head(&db, cas.as_ref(), &clock, &cp_name, project_fingerprint, session_slug)?
        };

        Ok(json!({
            "name": cp_name,
            "tagName": format!("checkpoint/{cp_name}"),
            "commitSha": commit_sha,
            "message": message.unwrap_or(&cp_name),
        }))
    }

    /// Creates a v2 explicit fork head (maps `git_create_branch` onto v2 Fork-First DAG).
    pub fn create_branch(
        &self,
        name: &str,
        from_ref: Option<&str>,
        checkout: bool,
    ) -> IpcResult<Value> {
        let trimmed = name.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return Err(IpcError::invalid_input("Invalid branch name"));
        }
        let (db, cas, clock) = self.open_store()?;

        // Attempt to fork the referenced head (or latest head) into a new branch head
        let sessions = db
            .list_sessions(&SessionListFilter {
                include_archived: false,
                limit: 10,
                ..Default::default()
            })
            .map_err(map_core_err)?;

        if let Some(first) = sessions.first() {
            let heads = db.list_heads(first.session.session_id).unwrap_or_default();
            let source_head = from_ref
                .and_then(|r| heads.iter().find(|h| h.head_id.as_str() == r))
                .or_else(|| pick_primary_head(&heads));

            if let Some(src) = source_head {
                let _ingest_guard = self
                    .maintenance_lock
                    .read()
                    .unwrap_or_else(|e| e.into_inner());
                let outcome = create_explicit_fork(
                    &ExplicitForkRequest {
                        session_id: first.session.session_id,
                        source_head_id: src.head_id.clone(),
                        target_device_id: self.resolve_device_id(),
                        target_owner_actor_id: None,
                        target_harness: src.harness,
                        branch_name: Some(trimmed.to_string()),
                        fork_reason: ForkReason::ManualFork,
                        target_conversation_id: None,
                        bind_locally: false,
                        created_at: None,
                    },
                    &db,
                    cas.as_ref(),
                    &clock,
                )
                .map_err(map_core_err)?;

                return Ok(json!({
                    "name": outcome.head.head_id.as_str(),
                    "commitSha": outcome.snapshot.snapshot_hash.as_str(),
                    "isCurrent": checkout,
                }));
            }
        }

        Ok(json!({
            "name": trimmed,
            "isCurrent": checkout,
        }))
    }

    /// Maps `git_switch_branch` cleanly in v2 (updates `defaultBranch` in config.json; zero `git`).
    pub fn switch_branch(&self, name: &str) -> IpcResult<Value> {
        let trimmed = name.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return Err(IpcError::invalid_input("Invalid branch name"));
        }
        let (db, _cas, _clock) = self.open_store()?;

        update_config(
            &self.paths,
            &ConfigPatch {
                default_branch: Some(trimmed.to_string()),
                ..Default::default()
            },
        )?;

        let commit_sha = if let Ok(hid) = HeadId::parse(trimmed) {
            db.list_sessions(&SessionListFilter {
                include_archived: false,
                limit: 500,
                ..Default::default()
            })
            .unwrap_or_default()
            .into_iter()
            .find_map(|item| {
                db.get_head(item.session.session_id, &hid)
                    .ok()
                    .flatten()
                    .and_then(|h| h.head_snapshot_hash.map(|s| s.as_str().to_string()))
            })
            .or_else(|| latest_snapshot_hash(&db))
        } else {
            latest_snapshot_hash(&db)
        };

        Ok(json!({
            "name": trimmed,
            "commitSha": commit_sha,
            "isCurrent": true,
        }))
    }

    /// Maps `git_delete_branch` cleanly in v2 by archiving a matching `SessionHead` if found.
    pub fn delete_branch(&self, name: &str) -> IpcResult<DeleteBranchResponse> {
        let trimmed = name.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return Err(IpcError::invalid_input("Invalid branch name"));
        }
        let (db, _cas, _clock) = self.open_store()?;
        if let Ok(hid) = HeadId::parse(trimmed) {
            let sessions = db
                .list_sessions(&SessionListFilter {
                    include_archived: true,
                    limit: 500,
                    ..Default::default()
                })
                .unwrap_or_default();
            for item in sessions {
                if let Ok(Some(mut head)) = db.get_head(item.session.session_id, &hid) {
                    head.status = HeadStatus::Archived;
                    let _ = db.upsert_head(&head);
                    break;
                }
            }
        }
        Ok(DeleteBranchResponse {
            deleted: trimmed.to_string(),
        })
    }

    /// Maps legacy `git_merge` cleanly onto v2 (v2 uses Fork-First Multi-Head coexistence + explicit
    /// `synthesize_heads`; returns a clean zero-conflict status without invoking `git`).
    pub fn merge_branch(&self, ref_name: &str, dry_run: bool) -> IpcResult<Value> {
        let _ = self.open_store()?;
        Ok(json!({
            "status": if dry_run { "dry_run" } else { "coexisting" },
            "merged": false,
            "conflictsDetected": 0,
            "conflictsResolved": 0,
            "resolutions": [],
            "sessionsTouched": [],
            "mergeCommit": Value::Null,
            "message": format!("Huma v2 preserves multi-head branches without destructive Git merges. Use Synthesize Heads to combine \"{ref_name}\" cleanly."),
        }))
    }

    // -----------------------------------------------------------------------
    // v1 -> v2 Lossless Migration & Git Layout Exporter (ADR-12)
    // -----------------------------------------------------------------------

    pub fn get_v1_migration_status(&self) -> V1MigrationStatus {
        let v1_repo_exists = self.paths.v1_repo_exists();
        let migrated = self.paths.v2_migrated();
        let report = if migrated {
            fs::read_to_string(&self.paths.v2_migration_report_path)
                .ok()
                .and_then(|raw| serde_json::from_str::<MigrationReport>(&raw).ok())
                .map(core_migration_report_to_dto)
        } else {
            None
        };

        V1MigrationStatus {
            v1_repo_exists,
            v1_home_path: self.paths.home.to_string_lossy().into_owned(),
            v2_home_path: self.paths.v2_home.to_string_lossy().into_owned(),
            migrated,
            report,
        }
    }

    /// Migrates an existing `~/.huma/repo/` v1 repository losslessly into `~/.huma/v2/`
    /// without invoking `git` and leaving `~/.huma/repo/` 100% untouched.
    pub fn run_v1_migration(
        &self,
        passphrase: Option<&str>,
        _overwrite: bool,
    ) -> IpcResult<V1MigrationReport> {
        if !self.paths.v1_repo_exists() {
            return Err(IpcError::not_found(format!(
                "No legacy v1 repository found at {}",
                self.paths.repo_dir.display()
            )));
        }

        // Best-effort cleanup of any legacy external v1 daemon PID before migrating
        crate::sync_service::stop_legacy_v1_daemon_if_present(&self.paths);

        let (db, cas, _clock) = self.open_store_inner(true)?;
        let opts = MigrationOptions {
            local_device_id: None,
            legacy_decryption_secret: passphrase
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string),
            enqueue_outbox_events: true,
            ..Default::default()
        };

        let _ingest_guard = self
            .maintenance_lock
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let report = migrate_v1_repo(
            &self.paths.home,
            &self.paths.v2_home,
            &db,
            &cas,
            &opts,
            |_| {},
        )
        .map_err(map_core_err)?;

        // Ensure config.json exists if v1 repo had none
        if !self.paths.config_path.is_file() {
            let now = now_iso_string();
            let cfg = json!({
                "schemaVersion": 2,
                "deviceId": report.config_summary.device_id,
                "deviceName": report.config_summary.device_name.clone().unwrap_or_else(default_device_name),
                "defaultBranch": report.config_summary.default_branch.clone().unwrap_or_else(|| "main".to_string()),
                "autoSync": report.config_summary.auto_sync,
                "defaultRemote": report.config_summary.default_remote,
                "harnesses": {},
                "remotes": report.config_summary.remotes,
                "createdAt": now,
                "updatedAt": now,
            });
            write_json_atomic(&self.paths.config_path, &cfg, 0o644)?;
        }

        Ok(core_migration_report_to_dto(report))
    }

    /// Exports projects/sessions/heads from `V2Database` + `LocalCasStore` into a human-readable
    /// Git-ready directory layout (`export_to_git_layout`, zero `git` dependency).
    pub fn export_git_layout(
        &self,
        out_dir: &str,
        project_fingerprint: Option<&str>,
        session_id: Option<&str>,
        head_id: Option<&str>,
        include_archived: bool,
    ) -> IpcResult<ExportGitLayoutResult> {
        let trimmed_out = out_dir.trim();
        if trimmed_out.is_empty() || trimmed_out.contains('\0') {
            return Err(IpcError::invalid_input("outDir cannot be empty."));
        }
        let (db, cas, _clock) = self.open_store()?;

        let project_id = match project_fingerprint.map(str::trim).filter(|s| !s.is_empty()) {
            Some(fp) => Some(
                ProjectId::new(fp)
                    .map_err(|e| IpcError::invalid_input(format!("Invalid projectFingerprint: {e}")))?,
            ),
            None => None,
        };
        let parsed_session_id = match session_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(sid) => Some(
                SessionId::from_str(sid)
                    .map_err(|e| IpcError::invalid_input(format!("Invalid sessionId: {e}")))?,
            ),
            None => None,
        };
        let parsed_head_id = match head_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(hid) => Some(
                HeadId::parse(hid)
                    .map_err(|e| IpcError::invalid_input(format!("Invalid headId: {e}")))?,
            ),
            None => None,
        };

        let opts = ExportGitOptions {
            out_dir: expand_tilde(trimmed_out),
            project_id,
            session_id: parsed_session_id,
            head_id: parsed_head_id,
            include_archived,
        };

        let report = export_to_git_layout(&db, &cas, &opts).map_err(map_core_err)?;
        Ok(ExportGitLayoutResult {
            out_dir: report.out_dir.to_string_lossy().into_owned(),
            projects_exported: report.projects_exported,
            sessions_exported: report.sessions_exported,
            heads_exported: report.heads_exported,
            turns_exported: report.turns_exported,
            artifacts_exported: report.artifacts_exported,
            skipped_unhydrated: report.skipped_unhydrated_artifacts.len(),
        })
    }

    /// Losslessly coalesces redundant local snapshots, prunes superseded 0-turn outbox events,
    /// and optionally reclaims orphaned `.hpack` / `.hchk` CAS files (`huma-core` Plan C).
    pub fn compact_local_storage(
        &self,
        dry_run: bool,
        keep_recent_hours: u64,
        prune_orphan_cas: bool,
    ) -> IpcResult<LocalCoalesceResult> {
        let _maint_guard = self
            .maintenance_lock
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let (db, cas, _clock) = self.open_store()?;
        let opts = huma_core::LocalCoalesceOptions {
            dry_run,
            keep_recent_hours,
            prune_orphan_cas,
            min_orphan_age_secs: self.min_orphan_age_secs,
        };
        let report = huma_core::coalesce_local_storage(&db, &cas, &opts).map_err(map_core_err)?;
        Ok(LocalCoalesceResult::from(report))
    }

    /// One-time safe v2.1.1 boot auto-heal guarded by `~/.huma/v2/.coalesced-v211`, followed by
    /// v2.1.3 lossless missing-pack self-heal whenever `~/.huma/v2/index.db` exists.
    ///
    /// If `~/.huma/v2/index.db` already exists and the v2.1.1 marker file has not been written yet
    /// (including users upgrading from v2.1.0 whose `.coalesced-v210` ran prior to dead-pack
    /// outbox pruning), runs `coalesce_local_storage`, logs reclaimed stats to `sync.log`, and
    /// atomically writes `.coalesced-v211` so subsequent launches skip coalescing.
    /// Even when `.coalesced-v211` already exists, runs [`huma_core::repair_missing_local_packs`]
    /// under the exclusive maintenance lock to self-heal any missing pending `.hpack` from SQLite.
    pub fn run_v210_boot_auto_heal_if_needed(&self) -> IpcResult<Option<LocalCoalesceResult>> {
        if !self.paths.v2_db_path.is_file() {
            return Ok(None);
        }

        let _maint_guard = self
            .maintenance_lock
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let (db, cas, _clock) = self.open_store_inner(true)?;

        let marker_path = self.paths.v2_home.join(".coalesced-v211");
        let coalesce_result = if !marker_path.exists() {
            let opts = huma_core::LocalCoalesceOptions {
                dry_run: false,
                keep_recent_hours: huma_core::DEFAULT_KEEP_RECENT_HOURS,
                prune_orphan_cas: true,
                min_orphan_age_secs: self.min_orphan_age_secs,
            };
            let report =
                huma_core::coalesce_local_storage(&db, &cas, &opts).map_err(map_core_err)?;
            let result = LocalCoalesceResult::from(report);

            crate::sync_service::append_sync_log(
                &self.paths.v2_sync_log_path,
                &format!(
                    "[auto-heal v2.1.1] coalesced local storage: snapshots_removed={} (identical={}), outbox_pruned={}, orphan_packs={}, orphan_chunks={}, bytes_reclaimed={}",
                    result.snapshots_removed,
                    result.identical_snapshots_removed,
                    result.outbox_events_pruned,
                    result.orphan_packs_removed,
                    result.orphan_chunks_removed,
                    result.bytes_reclaimed,
                ),
            );

            let marker_doc = json!({
                "version": env!("CARGO_PKG_VERSION"),
                "coalescedAt": now_iso_string(),
                "snapshotsRemoved": result.snapshots_removed,
                "identicalSnapshotsRemoved": result.identical_snapshots_removed,
                "outboxEventsPruned": result.outbox_events_pruned,
                "orphanPacksRemoved": result.orphan_packs_removed,
                "orphanChunksRemoved": result.orphan_chunks_removed,
                "bytesReclaimed": result.bytes_reclaimed,
            });
            write_json_atomic(&marker_path, &marker_doc, 0o644)?;
            Some(result)
        } else {
            None
        };

        let repair =
            huma_core::repair_missing_local_packs(&db, &cas, None).map_err(map_core_err)?;
        if repair.packs_rebuilt > 0 || repair.dangling_outbox_pruned > 0 {
            crate::sync_service::append_sync_log(
                &self.paths.v2_sync_log_path,
                &format!(
                    "[auto-heal v2.1.3] repaired missing local packs: packs_rebuilt={}, turns_preserved={}, turn_blob_chunks_restored={}, dangling_outbox_pruned={}",
                    repair.packs_rebuilt,
                    repair.turns_preserved,
                    repair.turn_blob_chunks_restored,
                    repair.dangling_outbox_pruned,
                ),
            );
        }

        Ok(coalesce_result)
    }

    /// Aggregates dense local-time daily activity across SQLite `turns` + `sessions` for the
    /// Notch-Style Menubar Popover (clamped to `7..=365`, default `182` days ending today).
    pub fn get_activity_heatmap(
        &self,
        harness: Option<&str>,
        days: Option<u32>,
    ) -> IpcResult<ActivityHeatmapReport> {
        let days_len = days.unwrap_or(182).clamp(7, 365) as usize;
        let normalized_harness = match harness.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) if raw.eq_ignore_ascii_case("all") => None,
            Some(raw) => {
                let parsed = HarnessId::from_str(raw)
                    .map_err(|e| IpcError::invalid_input(format!("Invalid harness: {e}")))?;
                Some(parsed.as_str().to_string())
            }
            None => None,
        };

        let today = Local::now().date_naive();
        let start_date = today - ChronoDuration::days((days_len - 1) as i64);
        let last_30d_start = today - ChronoDuration::days(29);
        let today_str = today.format("%Y-%m-%d").to_string();
        let last_30d_start_str = last_30d_start.format("%Y-%m-%d").to_string();
        let last_30d_utc_floor_str = (last_30d_start - ChronoDuration::days(1))
            .format("%Y-%m-%d")
            .to_string();

        if !self.paths.v2_db_path.is_file() {
            let empty_days = (0..days_len)
                .map(|i| {
                    let d = start_date + ChronoDuration::days(i as i64);
                    ActivityHeatmapDay {
                        date: d.format("%Y-%m-%d").to_string(),
                        sessions: 0,
                        turns: 0,
                        bytes: 0,
                    }
                })
                .collect();
            return Ok(ActivityHeatmapReport {
                harness: normalized_harness,
                days: empty_days,
                today_sessions: 0,
                today_turns: 0,
                last_30d_sessions: 0,
                last_30d_turns: 0,
                total_sessions: 0,
                total_turns: 0,
                active_days_30d: 0,
                peak_daily_turns: 0,
            });
        }

        let (db, _cas, _clock) = self.open_store_inner(true)?;
        let write_gen = db.write_generation();
        let cache_key: HeatmapCacheKey =
            (normalized_harness.clone(), days_len, today_str.clone());
        if let Ok(cache) = self.heatmap_cache.lock() {
            if let Some((cached_gen, cached_report)) = cache.get(&cache_key) {
                if *cached_gen == write_gen {
                    return Ok(cached_report.clone());
                }
            }
        }

        #[derive(Default)]
        struct DayBucket {
            sessions: u64,
            turns: u64,
            bytes: u64,
        }

        let (day_map, total_sessions, total_turns, last_30d_sessions) = db
            .with_read_connection(|conn| {
                let mut buckets: HashMap<String, DayBucket> = HashMap::new();
                let mut total_turns_acc = 0u64;

                // 1. Grouped daily turn metrics over turns CROSS JOIN sessions (localtime).
                //    Using `t.content_bytes` + `CROSS JOIN` guarantees SQLite satisfies this
                //    purely via covering index `idx_turns_created_session_bytes` (and
                //    `idx_sessions_origin_harness` / PK) with zero table-page reads.
                if let Some(harness_str) = normalized_harness.as_deref() {
                    let mut stmt = conn.prepare_cached(
                        "SELECT
                             COALESCE(date(t.created_at, 'localtime'), substr(t.created_at, 1, 10)) AS day_key,
                             COUNT(DISTINCT t.session_id) AS session_cnt,
                             COUNT(*) AS turn_cnt,
                             COALESCE(SUM(t.content_bytes), 0) AS byte_cnt
                         FROM turns t
                         CROSS JOIN sessions s
                         WHERE s.origin_harness = ?1
                           AND s.session_id = t.session_id
                         GROUP BY day_key",
                    )?;
                    let rows = stmt.query_map(rusqlite::params![harness_str], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                            r.get::<_, i64>(3)?,
                        ))
                    })?;
                    for row in rows {
                        let (day_key, sess_cnt, turn_cnt, byte_cnt) = row?;
                        let s_u64 = sess_cnt.max(0) as u64;
                        let t_u64 = turn_cnt.max(0) as u64;
                        let b_u64 = byte_cnt.max(0) as u64;
                        total_turns_acc = total_turns_acc.saturating_add(t_u64);
                        let entry = buckets.entry(day_key).or_default();
                        entry.sessions = entry.sessions.saturating_add(s_u64);
                        entry.turns = entry.turns.saturating_add(t_u64);
                        entry.bytes = entry.bytes.saturating_add(b_u64);
                    }
                } else {
                    let mut stmt = conn.prepare_cached(
                        "SELECT
                             COALESCE(date(t.created_at, 'localtime'), substr(t.created_at, 1, 10)) AS day_key,
                             COUNT(DISTINCT t.session_id) AS session_cnt,
                             COUNT(*) AS turn_cnt,
                             COALESCE(SUM(t.content_bytes), 0) AS byte_cnt
                         FROM turns t
                         CROSS JOIN sessions s
                         WHERE s.session_id = t.session_id
                         GROUP BY day_key",
                    )?;
                    let rows = stmt.query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                            r.get::<_, i64>(3)?,
                        ))
                    })?;
                    for row in rows {
                        let (day_key, sess_cnt, turn_cnt, byte_cnt) = row?;
                        let s_u64 = sess_cnt.max(0) as u64;
                        let t_u64 = turn_cnt.max(0) as u64;
                        let b_u64 = byte_cnt.max(0) as u64;
                        total_turns_acc = total_turns_acc.saturating_add(t_u64);
                        let entry = buckets.entry(day_key).or_default();
                        entry.sessions = entry.sessions.saturating_add(s_u64);
                        entry.turns = entry.turns.saturating_add(t_u64);
                        entry.bytes = entry.bytes.saturating_add(b_u64);
                    }
                }

                // 2. Total distinct sessions matching optional origin_harness
                let total_sessions_cnt: u64 = if let Some(harness_str) = normalized_harness.as_deref()
                {
                    conn.query_row(
                        "SELECT COUNT(*) FROM sessions s WHERE s.origin_harness = ?1",
                        rusqlite::params![harness_str],
                        |r| r.get::<_, i64>(0),
                    )?
                    .max(0) as u64
                } else {
                    conn.query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get::<_, i64>(0))?
                        .max(0) as u64
                };

                // 3. Distinct sessions with >= 1 turn in the last 30 local days.
                //    `t.created_at >= ?4` (padded by -1 day for UTC±14h safety) turns this into
                //    a small covering-index range seek on `idx_turns_created_session_bytes`.
                //    Wrapping `t.session_id` in `COALESCE(t.session_id, '')` prevents SQLite from
                //    picking a full-table-heap `SCAN t USING INDEX idx_turns_session_hlc` solely
                //    to avoid a tiny temp B-tree for `COUNT(DISTINCT ...)`.
                let mut last_30d_sessions_cnt: u64 =
                    if let Some(harness_str) = normalized_harness.as_deref() {
                        conn.query_row(
                            "SELECT COUNT(DISTINCT COALESCE(t.session_id, ''))
                             FROM turns t
                             CROSS JOIN sessions s
                             WHERE s.origin_harness = ?1
                               AND s.session_id = t.session_id
                               AND t.created_at >= ?4
                               AND COALESCE(date(t.created_at, 'localtime'), substr(t.created_at, 1, 10)) >= ?2
                               AND COALESCE(date(t.created_at, 'localtime'), substr(t.created_at, 1, 10)) <= ?3",
                            rusqlite::params![
                                harness_str,
                                &last_30d_start_str,
                                &today_str,
                                &last_30d_utc_floor_str
                            ],
                            |r| r.get::<_, i64>(0),
                        )?
                        .max(0) as u64
                    } else {
                        conn.query_row(
                            "SELECT COUNT(DISTINCT COALESCE(t.session_id, ''))
                             FROM turns t
                             CROSS JOIN sessions s
                             WHERE s.session_id = t.session_id
                               AND t.created_at >= ?3
                               AND COALESCE(date(t.created_at, 'localtime'), substr(t.created_at, 1, 10)) >= ?1
                               AND COALESCE(date(t.created_at, 'localtime'), substr(t.created_at, 1, 10)) <= ?2",
                            rusqlite::params![
                                &last_30d_start_str,
                                &today_str,
                                &last_30d_utc_floor_str
                            ],
                            |r| r.get::<_, i64>(0),
                        )?
                        .max(0) as u64
                    };

                // 4. Fallback for sessions with 0 turns using session updated_hlc / created_at
                {
                    let fallback_rows: Vec<(String, String)> =
                        if let Some(harness_str) = normalized_harness.as_deref() {
                            let mut stmt = conn.prepare_cached(
                                "SELECT s.created_at, s.updated_hlc
                                 FROM sessions s
                                 WHERE s.origin_harness = ?1
                                   AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.session_id = s.session_id)",
                            )?;
                            let rows = stmt.query_map(rusqlite::params![harness_str], |r| {
                                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                            })?;
                            rows.collect::<Result<Vec<_>, _>>()?
                        } else {
                            let mut stmt = conn.prepare_cached(
                                "SELECT s.created_at, s.updated_hlc
                                 FROM sessions s
                                 WHERE NOT EXISTS (SELECT 1 FROM turns t WHERE t.session_id = s.session_id)",
                            )?;
                            let rows = stmt.query_map([], |r| {
                                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                            })?;
                            rows.collect::<Result<Vec<_>, _>>()?
                        };
                    for (created_at, updated_hlc) in fallback_rows {
                        if let Some(d) = parse_session_fallback_local_date(&updated_hlc, &created_at)
                        {
                            let key = d.format("%Y-%m-%d").to_string();
                            let entry = buckets.entry(key).or_default();
                            entry.sessions = entry.sessions.saturating_add(1);
                            if d >= last_30d_start && d <= today {
                                last_30d_sessions_cnt = last_30d_sessions_cnt.saturating_add(1);
                            }
                        }
                    }
                }

                Ok((
                    buckets,
                    total_sessions_cnt,
                    total_turns_acc,
                    last_30d_sessions_cnt,
                ))
            })
            .map_err(map_core_err)?;

        let mut days_vec = Vec::with_capacity(days_len);
        let mut peak_daily_turns = 0u64;
        for i in 0..days_len {
            let d = start_date + ChronoDuration::days(i as i64);
            let key = d.format("%Y-%m-%d").to_string();
            let (sessions, turns, bytes) = day_map
                .get(&key)
                .map(|b| (b.sessions, b.turns, b.bytes))
                .unwrap_or((0, 0, 0));
            if turns > peak_daily_turns {
                peak_daily_turns = turns;
            }
            days_vec.push(ActivityHeatmapDay {
                date: key,
                sessions,
                turns,
                bytes,
            });
        }

        let (today_sessions, today_turns) = day_map
            .get(&today_str)
            .map(|b| (b.sessions, b.turns))
            .unwrap_or((0, 0));

        let mut last_30d_turns = 0u64;
        let mut active_days_30d = 0u64;
        for offset in 0..30i64 {
            let d = last_30d_start + ChronoDuration::days(offset);
            let key = d.format("%Y-%m-%d").to_string();
            if let Some(b) = day_map.get(&key) {
                last_30d_turns = last_30d_turns.saturating_add(b.turns);
                if b.turns > 0 || b.sessions > 0 {
                    active_days_30d += 1;
                }
            }
        }

        let report = ActivityHeatmapReport {
            harness: normalized_harness,
            days: days_vec,
            today_sessions,
            today_turns,
            last_30d_sessions,
            last_30d_turns,
            total_sessions,
            total_turns,
            active_days_30d,
            peak_daily_turns,
        };

        if let Ok(mut cache) = self.heatmap_cache.lock() {
            if cache.len() >= 64 && !cache.contains_key(&cache_key) {
                cache.clear();
            }
            cache.insert(cache_key, (write_gen, report.clone()));
        }

        Ok(report)
    }
}

fn search_sessions_on_db(
    db: &V2Database,
    query: &str,
    project_fingerprint: Option<&str>,
    harness: Option<&str>,
    limit: usize,
) -> IpcResult<SearchSessionsResult> {
    let started = Instant::now();
    let effective_limit = limit.clamp(1, 200);
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return Ok(SearchSessionsResult {
            query: String::new(),
            duration_ms: 0,
            session_hits: Vec::new(),
            turn_hits: Vec::new(),
        });
    }

    let want_fp = project_fingerprint
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let want_harness = match harness.map(str::trim).filter(|s| !s.is_empty()) {
        Some(h) => Some(
            HarnessId::from_str(h)
                .map_err(|e| IpcError::invalid_input(format!("Invalid harness: {e}")))?,
        ),
        None => None,
    };

    let fetch_limit = if want_fp.is_some() || want_harness.is_some() {
        effective_limit.saturating_mul(4).min(400)
    } else {
        effective_limit
    };

    let raw = db
        .search_sessions_and_turns(trimmed, fetch_limit)
        .map_err(map_core_err)?;

    let mut session_project_cache: HashMap<SessionId, String> = HashMap::new();
    let mut session_hits = Vec::new();
    for hit in raw.sessions {
        session_project_cache.insert(hit.session_id, hit.project_id.as_str().to_string());
        if let Some(fp) = want_fp {
            if hit.project_id.as_str() != fp {
                continue;
            }
        }
        if let Some(h) = want_harness {
            if hit.origin_harness != h {
                continue;
            }
        }
        let snippet = format!("{} ({})", hit.title, hit.display_slug);
        session_hits.push(SearchSessionHit {
            session_id: hit.session_id.to_string(),
            project_fingerprint: hit.project_id.as_str().to_string(),
            title: hit.title,
            display_slug: hit.display_slug,
            snippet,
        });
        if session_hits.len() >= effective_limit {
            break;
        }
    }

    let mut turn_hits = Vec::new();
    for hit in raw.turns {
        if let Some(h) = want_harness {
            if hit.source_harness != h {
                continue;
            }
        }
        if let Some(fp) = want_fp {
            let proj_fp = if let Some(cached) = session_project_cache.get(&hit.session_id) {
                cached.clone()
            } else {
                let fetched = db
                    .get_session(hit.session_id)
                    .ok()
                    .flatten()
                    .map(|s| s.project_id.as_str().to_string())
                    .unwrap_or_default();
                session_project_cache.insert(hit.session_id, fetched.clone());
                fetched
            };
            if proj_fp != fp {
                continue;
            }
        }
        turn_hits.push(SearchTurnHit {
            turn_hash: hit.turn_hash.to_string(),
            session_id: hit.session_id.to_string(),
            role: hit.role.as_str().to_string(),
            snippet: hit.content_preview,
            created_at: hit.created_at,
        });
        if turn_hits.len() >= effective_limit {
            break;
        }
    }

    Ok(SearchSessionsResult {
        query: trimmed.to_string(),
        duration_ms: started.elapsed().as_millis() as u64,
        session_hits,
        turn_hits,
    })
}

fn parse_session_fallback_local_date(updated_hlc: &str, created_at: &str) -> Option<NaiveDate> {
    if let Some(dt_utc) = Hlc::from_str(updated_hlc.trim())
        .ok()
        .filter(|hlc| hlc.physical_ms > 0)
        .and_then(|hlc| Utc.timestamp_millis_opt(hlc.physical_ms as i64).single())
    {
        return Some(dt_utc.with_timezone(&Local).date_naive());
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(created_at.trim()) {
        return Some(dt.with_timezone(&Local).date_naive());
    }
    created_at
        .trim()
        .get(0..10)
        .and_then(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
}

/// Pure-Rust Antigravity skill installer/uninstaller (replaces legacy `huma setup antigravity`).
pub fn setup_antigravity_skill_sync(uninstall: bool) -> IpcResult<SetupAntigravityResponse> {
    let skill_dir = crate::paths::user_home_dir()
        .join(".gemini")
        .join("config")
        .join("skills")
        .join("huma");
    let skill_file = skill_dir.join("SKILL.md");

    if uninstall {
        if skill_dir.exists() {
            fs::remove_dir_all(&skill_dir).map_err(|e| {
                IpcError::io(
                    format!("Failed to remove Antigravity skill at {}", skill_dir.display()),
                    e,
                )
            })?;
            return Ok(SetupAntigravityResponse {
                action: "uninstalled".to_string(),
                skill_path: skill_dir.to_string_lossy().into_owned(),
            });
        }
        return Ok(SetupAntigravityResponse {
            action: "not_installed".to_string(),
            skill_path: skill_dir.to_string_lossy().into_owned(),
        });
    }

    fs::create_dir_all(&skill_dir).map_err(|e| {
        IpcError::io(
            format!("Failed to create skill directory {}", skill_dir.display()),
            e,
        )
    })?;
    let content = "---\nname: huma\ndescription: Reference Huma Desktop v2 synchronized multi-head AI coding sessions and handoff context.\n---\n\n# Huma Session Sync\n\nHuma Desktop v2 automatically indexes and syncs local Antigravity and multi-agent sessions inside `~/.huma/v2/`.\n";
    fs::write(&skill_file, content).map_err(|e| {
        IpcError::io(
            format!("Failed to write skill file {}", skill_file.display()),
            e,
        )
    })?;

    Ok(SetupAntigravityResponse {
        action: "installed".to_string(),
        skill_path: skill_dir.to_string_lossy().into_owned(),
    })
}

// ---------------------------------------------------------------------------
// Helpers & Conversions
// ---------------------------------------------------------------------------

pub fn map_core_err(err: huma_core::CoreError) -> IpcError {
    match err {
        huma_core::CoreError::NotFound { entity, id } => {
            IpcError::not_found(format!("{entity} not found: {id}"))
        }
        huma_core::CoreError::InvalidIdentifier {
            kind,
            value,
            reason,
        } => IpcError::invalid_input(format!("Invalid {kind} \"{value}\": {reason}")),
        other => IpcError::with_detail("CORE_ERROR", other.to_string(), ""),
    }
}

pub fn default_device_name() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "Huma-Desktop".to_string())
}

pub fn default_device_id() -> String {
    sanitize_device_id(&default_device_name())
}

pub fn hlc_to_iso(hlc: Hlc) -> String {
    Utc.timestamp_millis_opt(hlc.physical_ms as i64)
        .single()
        .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Millis, true))
        .unwrap_or_else(now_iso_string)
}

fn format_restore_mode(mode: RestoreMode) -> &'static str {
    match mode {
        RestoreMode::Auto => "auto",
        RestoreMode::Native => "native",
        RestoreMode::ConversationService => "conversation-service",
        RestoreMode::Handoff => "handoff",
        RestoreMode::AgyCli => "agy-cli",
    }
}

pub fn session_head_to_summary(head: &SessionHead) -> SessionHeadSummary {
    SessionHeadSummary {
        head_id: head.head_id.as_str().to_string(),
        session_id: head.session_id.to_string(),
        owner_device_id: head.owner_device_id.clone(),
        harness: head.harness.as_str().to_string(),
        source_conversation_id: head.source_conversation_id.clone(),
        head_snapshot_hash: head.head_snapshot_hash.as_ref().map(|h| h.to_string()),
        tip_turn_hash: head.tip_turn_hash.as_ref().map(|h| h.to_string()),
        forked_from_head_id: head
            .forked_from
            .as_ref()
            .map(|f| f.head_id.as_str().to_string()),
        forked_from_turn_hash: head
            .forked_from
            .as_ref()
            .and_then(|f| f.turn_hash.as_ref().map(|h| h.to_string())),
        fork_reason: head
            .forked_from
            .as_ref()
            .map(|f| f.reason.as_str().to_string()),
        status: head.status.as_str().to_string(),
        turn_count: head.turn_count,
        artifact_count: head.artifact_count,
        has_native_mirror: head.has_native_mirror,
        native_mirror_hydrated: head.native_mirror_hydrated,
        native_mirror_redacted: head.native_mirror_redacted,
        last_turn_at: head.last_turn_at.clone(),
        updated_at: hlc_to_iso(head.updated_hlc),
    }
}

pub fn dlp_audit_to_dto(ev: DlpAuditEvent) -> DlpAuditEventItem {
    DlpAuditEventItem {
        id: ev.id.unwrap_or(0).to_string(),
        session_id: ev.session_id.to_string(),
        head_id: ev.head_id.as_str().to_string(),
        target_kind: match ev.target_kind {
            DlpTargetKind::Turn => "turn",
            DlpTargetKind::UserArtifact => "user_artifact",
            DlpTargetKind::NativeMirror => "native_mirror",
        }
        .to_string(),
        target_ref: ev.target_ref,
        rule_id: ev.rule_id,
        action_taken: match ev.action_taken {
            DlpActionTaken::Redacted => "redacted",
            DlpActionTaken::Stripped => "stripped",
            DlpActionTaken::Blocked => "blocked",
            DlpActionTaken::Warned => "warned",
        }
        .to_string(),
        match_count: ev.match_count,
        created_at: ev.created_at,
    }
}

fn core_migration_report_to_dto(report: MigrationReport) -> V1MigrationReport {
    V1MigrationReport {
        projects_migrated: report.v2_project_count,
        sessions_migrated: report.v2_session_count,
        heads_migrated: report.sessions.len() as u64,
        turns_migrated: report.v2_turn_count,
        artifacts_migrated: report.v2_artifact_count,
        missing_blobs_count: report.missing_blobs.len() as u64,
        v1_untouched: true,
        migrated_at: report.migrated_at,
    }
}

fn pick_primary_head(heads: &[SessionHead]) -> Option<&SessionHead> {
    heads
        .iter()
        .filter(|h| h.status == HeadStatus::Active)
        .max_by_key(|h| h.updated_hlc)
        .or_else(|| heads.iter().max_by_key(|h| h.updated_hlc))
}

fn project_to_legacy_meta(project: &Project) -> Value {
    json!({
        "schemaVersion": 2,
        "fingerprint": project.project_id.as_str(),
        "name": project.name,
        "kind": project.kind.as_str(),
        "gitRootCommit": project.git_root_commit,
        "gitRemoteUrl": project.git_remote_url,
        "harnesses": project.harnesses.iter().map(|h| h.as_str()).collect::<Vec<_>>(),
        "createdAt": project.created_at,
        "updatedAt": hlc_to_iso(project.updated_hlc),
    })
}

fn session_to_legacy_meta(
    session: &Session,
    active_head: Option<&SessionHead>,
    tags: &[String],
) -> Value {
    let source_harness = active_head
        .map(|h| h.harness.as_str())
        .unwrap_or_else(|| session.origin_harness.as_str());
    let source_conv = active_head
        .and_then(|h| h.source_conversation_id.as_deref())
        .or(session.origin_conversation_id.as_deref());
    let source_device = active_head
        .map(|h| h.owner_device_id.as_str())
        .unwrap_or(session.origin_device_id.as_str());

    json!({
        "schemaVersion": 2,
        "id": session.session_id.to_string(),
        "slug": session.display_slug,
        "title": session.title,
        "sourceHarness": source_harness,
        "sourceConversationId": source_conv,
        "sourceDevice": source_device,
        "codeCommitSha": Value::Null,
        "codeBranch": Value::Null,
        "tags": tags,
        "createdAt": session.created_at,
        "updatedAt": hlc_to_iso(session.updated_hlc),
    })
}

fn turn_to_frontend_value(turn: &TurnObject, sequence: u64) -> Value {
    json!({
        "schemaVersion": 2,
        "id": turn.turn_hash.as_str(),
        "turnHash": turn.turn_hash.as_str(),
        "parentTurnIds": turn.parent_turn_ids.iter().map(|h| h.as_str()).collect::<Vec<_>>(),
        "sequence": sequence,
        "stepIndex": turn.step_index,
        "role": turn.role.as_str(),
        "type": turn.turn_type.as_str(),
        "sourceHarness": turn.source_harness.as_str(),
        "sourceDevice": turn.source_device,
        "createdAt": turn.created_at,
        "model": turn.model,
        "status": turn.status.as_str(),
        "content": turn.content,
        "thinking": turn.thinking,
        "dlpRedactions": turn.dlp_redactions,
    })
}

fn snapshot_to_log_entry(
    snap: &SnapshotObject,
    session: &Session,
    head: &SessionHead,
) -> GitLogEntry {
    let sha = snap.snapshot_hash.as_str().to_string();
    let short_sha: String = sha.chars().take(7).collect();
    let checkpoints = snap
        .checkpoint_name
        .as_ref()
        .map(|c| vec![format!("checkpoint/{c}")])
        .unwrap_or_default();
    let mut refs = vec![head.head_id.as_str().to_string()];
    refs.extend(checkpoints.iter().cloned());

    let subject = match (&snap.checkpoint_name, snap.snapshot_kind) {
        (Some(cp), _) => format!("Checkpoint {cp}: {}", session.title),
        (None, SnapshotKind::Synthesize) => format!("Synthesize heads: {}", session.title),
        (None, SnapshotKind::Fork) => {
            format!("Fork head ({}): {}", head.harness.as_str(), session.title)
        }
        _ => format!("Snapshot ({}): {}", head.harness.as_str(), session.title),
    };

    let mut trailers = HashMap::new();
    trailers.insert("Huma-Device".to_string(), head.owner_device_id.clone());
    trailers.insert("Huma-Harness".to_string(), head.harness.as_str().to_string());
    trailers.insert("Huma-Head".to_string(), head.head_id.as_str().to_string());
    trailers.insert(
        "Huma-Project".to_string(),
        session.project_id.as_str().to_string(),
    );

    GitLogEntry {
        sha,
        short_sha,
        parents: snap
            .parent_snapshot_hash
            .iter()
            .map(|h| h.as_str().to_string())
            .collect(),
        refs,
        branches: vec![head.head_id.as_str().to_string()],
        checkpoints,
        author_name: head.owner_device_id.clone(),
        author_email: format!("{}@huma.local", head.owner_device_id),
        authored_at: snap.created_at.clone(),
        subject,
        body: String::new(),
        trailers,
        projects_touched: vec![session.project_id.as_str().to_string()],
        sessions_touched: vec![session.display_slug.clone()],
        files_count: snap.artifacts.len().max(1) as u64,
        insertions: 0,
        deletions: 0,
    }
}

fn latest_snapshot_hash(db: &V2Database) -> Option<String> {
    db.with_read_connection(|conn| {
        let mut stmt =
            conn.prepare("SELECT snapshot_hash FROM snapshots ORDER BY hlc DESC LIMIT 1")?;
        let mut rows = stmt.query([])?;
        if let Some(row) = rows.next()? {
            Ok(Some(row.get::<_, String>(0)?))
        } else {
            Ok(None)
        }
    })
    .ok()
    .flatten()
}

fn resolve_snapshot_by_prefix(db: &V2Database, sha_or_prefix: &str) -> IpcResult<SnapshotObject> {
    let trimmed = sha_or_prefix.trim();
    if trimmed.is_empty() {
        return Err(IpcError::invalid_input("Snapshot SHA cannot be empty."));
    }
    if let Ok(full) = ContentHash::parse(trimmed) {
        if let Some(snap) = db.get_snapshot(&full).map_err(map_core_err)? {
            return Ok(snap);
        }
    }
    let found_hash: Option<String> = db
        .with_read_connection(|conn| {
            let pattern = format!("{trimmed}%");
            if let Some(h) = conn
                .prepare(
                    "SELECT snapshot_hash FROM snapshots WHERE snapshot_hash LIKE ?1 ORDER BY hlc DESC LIMIT 1",
                )?
                .query(rusqlite::params![pattern])?
                .next()?
                .map(|r| r.get::<_, String>(0))
                .transpose()?
            {
                return Ok(Some(h));
            }
            if let Some(h) = conn
                .prepare(
                    "SELECT head_snapshot_hash FROM session_heads WHERE head_id = ?1 AND head_snapshot_hash IS NOT NULL ORDER BY updated_hlc DESC LIMIT 1",
                )?
                .query(rusqlite::params![trimmed])?
                .next()?
                .map(|r| r.get::<_, String>(0))
                .transpose()?
            {
                return Ok(Some(h));
            }
            let cp_name = trimmed.strip_prefix("checkpoint/").unwrap_or(trimmed);
            Ok(conn
                .prepare(
                    "SELECT snapshot_hash FROM snapshots WHERE checkpoint_name = ?1 ORDER BY hlc DESC LIMIT 1",
                )?
                .query(rusqlite::params![cp_name])?
                .next()?
                .map(|r| r.get::<_, String>(0))
                .transpose()?)
        })
        .map_err(map_core_err)?;

    let hash_str = found_hash
        .ok_or_else(|| IpcError::not_found(format!("Snapshot not found: \"{trimmed}\"")))?;
    let ch = ContentHash::parse(&hash_str).map_err(map_core_err)?;
    db.get_snapshot(&ch)
        .map_err(map_core_err)?
        .ok_or_else(|| IpcError::not_found(format!("Snapshot not found: \"{trimmed}\"")))
}

fn resolve_session(
    db: &V2Database,
    session_id_opt: Option<&str>,
    project_fingerprint: Option<&str>,
    session_slug: Option<&str>,
) -> IpcResult<Session> {
    // 1. Direct UUIDv7 sessionId lookup
    if let Some(raw_sid) = session_id_opt.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(sid) = SessionId::from_str(raw_sid) {
            if let Some(sess) = db.get_session(sid).map_err(map_core_err)? {
                return Ok(sess);
            }
        }
    }

    // 2. Fallback: session_slug itself may be a UUIDv7 sessionId
    if let Some(raw_slug) = session_slug.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(sid) = SessionId::from_str(raw_slug) {
            if let Some(sess) = db.get_session(sid).map_err(map_core_err)? {
                return Ok(sess);
            }
        }
    }

    // 3. Lookup by (project_fingerprint, display_slug) or display_slug / origin_conversation_id
    let proj_filter = project_fingerprint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|fp| ProjectId::new(fp).ok());

    let items = db
        .list_sessions(&SessionListFilter {
            project_id: proj_filter,
            include_archived: true,
            limit: 2_000,
            ..Default::default()
        })
        .map_err(map_core_err)?;

    if let Some(slug) = session_slug.map(str::trim).filter(|s| !s.is_empty()) {
        // Also support "<projectFingerprint>/<slug>" targets
        let target_slug = slug.rsplit('/').next().unwrap_or(slug);
        if let Some(found) = items.into_iter().find(|it| {
            it.session.display_slug == target_slug
                || it.session.session_id.to_string() == target_slug
                || it.session.origin_conversation_id.as_deref() == Some(target_slug)
        }) {
            return Ok(found.session);
        }
    }

    Err(IpcError::not_found(format!(
        "Session not found: {}/{}",
        project_fingerprint.unwrap_or("*"),
        session_slug.or(session_id_opt).unwrap_or("")
    )))
}

fn count_missing_local_chunks(
    db: &V2Database,
    cas: &LocalCasStore,
    head: &SessionHead,
) -> IpcResult<usize> {
    let Some(ref snap_hash) = head.head_snapshot_hash else {
        return Ok(0);
    };
    let Some(snap) = db.get_snapshot(snap_hash).map_err(map_core_err)? else {
        return Ok(0);
    };
    let mut missing = 0usize;
    for art in &snap.artifacts {
        if art.dlp_status == DlpStatus::StrippedByPolicy {
            continue;
        }
        for ch in &art.chunk_hashes {
            if !huma_core::traits::CasStore::has_chunk(cas, ch.as_str()) {
                missing += 1;
            }
        }
    }
    Ok(missing)
}

fn create_checkpoint_on_latest_head(
    db: &V2Database,
    cas: &LocalCasStore,
    clock: &HlcClock,
    cp_name: &str,
    project_fingerprint: Option<&str>,
    session_slug: Option<&str>,
) -> IpcResult<Option<String>> {
    let proj_filter = project_fingerprint
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|fp| ProjectId::new(fp).ok());
    let sessions = db
        .list_sessions(&SessionListFilter {
            project_id: proj_filter,
            include_archived: false,
            limit: 100,
            ..Default::default()
        })
        .map_err(map_core_err)?;

    let target_session = if let Some(slug) = session_slug.map(str::trim).filter(|s| !s.is_empty()) {
        sessions
            .into_iter()
            .find(|s| s.session.display_slug == slug || s.session.session_id.to_string() == slug)
            .map(|s| s.session)
    } else {
        sessions.into_iter().next().map(|s| s.session)
    };

    let Some(session) = target_session else {
        return Ok(None);
    };
    let heads = db.list_heads(session.session_id).map_err(map_core_err)?;
    let Some(mut head) = pick_primary_head(&heads).cloned() else {
        return Ok(None);
    };

    let prev_snap = head
        .head_snapshot_hash
        .as_ref()
        .and_then(|h| db.get_snapshot(h).ok().flatten());
    let hlc = clock.tick();
    let created_at = now_iso_string();
    let artifacts = prev_snap
        .as_ref()
        .map(|s| s.artifacts.clone())
        .unwrap_or_default();
    let context_blob_sha256 = prev_snap.as_ref().and_then(|s| s.context_blob_sha256.clone());

    let snap_hash = huma_core::hash::hash_snapshot(&huma_core::hash::SnapshotHashInput {
        session_id: session.session_id,
        head_id: head.head_id.clone(),
        parent_snapshot_hash: head.head_snapshot_hash.clone(),
        tip_turn_hash: head.tip_turn_hash.clone(),
        snapshot_kind: SnapshotKind::Checkpoint,
        checkpoint_name: Some(cp_name.to_string()),
        context_blob_sha256: context_blob_sha256.clone(),
        artifacts: artifacts.clone(),
        created_at: created_at.clone(),
    })
    .map_err(map_core_err)?;

    let mut snapshot = SnapshotObject {
        snapshot_hash: snap_hash.clone(),
        session_id: session.session_id,
        head_id: head.head_id.clone(),
        parent_snapshot_hash: head.head_snapshot_hash.clone(),
        tip_turn_hash: head.tip_turn_hash.clone(),
        snapshot_kind: SnapshotKind::Checkpoint,
        checkpoint_name: Some(cp_name.to_string()),
        context_blob_sha256,
        artifacts,
        pack_hash: None,
        created_at,
        hlc,
    };

    let pack_entry = huma_core::cas::pack_entry_for_snapshot(&snapshot).map_err(map_core_err)?;
    let pack_receipt = huma_core::traits::CasStore::write_pack(cas, &[pack_entry])
        .map_err(map_core_err)?;
    let pack_hash = pack_receipt.pack_hash.clone();
    snapshot.pack_hash = Some(pack_hash.clone());

    let required_chunks: Vec<ContentHash> = snapshot
        .artifacts
        .iter()
        .filter(|a| a.dlp_status != DlpStatus::StrippedByPolicy)
        .flat_map(|a| a.chunk_hashes.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let head_hlc = clock.tick();
    head.head_snapshot_hash = Some(snap_hash.clone());
    head.updated_hlc = head_hlc;

    let head_advance = HwalEvent {
        event_id: Uuid::now_v7(),
        hlc: head_hlc,
        payload: HwalEventPayload::HeadAdvance {
            project_id: session.project_id.clone(),
            session_id: session.session_id,
            head_id: head.head_id.clone(),
            harness: head.harness,
            source_conversation_id: head.source_conversation_id.clone(),
            snapshot_hash: snap_hash.clone(),
            tip_turn_hash: head.tip_turn_hash.clone(),
            pack_hash,
            required_chunks,
            turn_blob_chunks: Vec::new(),
            forked_from: head.forked_from.clone(),
        },
    };
    let head_outbox =
        hwal_event_to_outbox_record(&head_advance, &snapshot.created_at).map_err(map_core_err)?;

    db.with_immediate_tx(|tx| {
        tx.insert_snapshot(&snapshot)?;
        tx.upsert_head(&head)?;
        tx.enqueue_outbox_event(&head_outbox)?;
        Ok(())
    })
    .map_err(map_core_err)?;

    Ok(Some(snap_hash.to_string()))
}

pub fn read_device_paths_map(paths: &HumaPaths) -> HashMap<String, Vec<String>> {
    let mut map = HashMap::new();
    let candidate = if paths.v2_home.join("device-paths.json").is_file() {
        paths.v2_home.join("device-paths.json")
    } else {
        paths.device_paths_path.clone()
    };
    let Ok(raw) = fs::read_to_string(&candidate) else {
        return map;
    };
    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
        return map;
    };
    if let Some(projects) = val.get("projects").and_then(Value::as_object) {
        for (fp, entry) in projects {
            let paths_vec = entry
                .get("paths")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(ToString::to_string)
                        .collect()
                })
                .unwrap_or_default();
            map.insert(fp.clone(), paths_vec);
        }
    }
    map
}

fn merge_device_paths(
    paths: &HumaPaths,
    updates: &BTreeMap<String, BTreeSet<String>>,
) -> IpcResult<()> {
    let target_path = paths.v2_home.join("device-paths.json");
    let mut existing = read_device_paths_map(paths);
    let mut changed = false;
    for (fp, new_paths) in updates {
        let entry = existing.entry(fp.clone()).or_default();
        for p in new_paths {
            if !entry.contains(p) {
                entry.push(p.clone());
                changed = true;
            }
        }
    }
    if !changed && target_path.is_file() {
        return Ok(());
    }
    let mut projects_obj = Map::new();
    for (fp, list) in existing {
        projects_obj.insert(fp, json!({ "paths": list }));
    }
    let doc = json!({
        "schemaVersion": 2,
        "projects": projects_obj,
        "updatedAt": now_iso_string(),
    });
    write_json_atomic(&target_path, &doc, 0o644)
}

/// Ensures path is within non-TCC boundaries (delegating to `huma_core::tcc`).
pub fn is_tcc_safe_watch_path(path: &Path, home_dir: &Path) -> bool {
    let p_str = path.to_string_lossy();
    let h_str = home_dir.to_string_lossy();
    !is_macos_tcc_protected_path_for(&p_str, Some(&h_str), cfg!(target_os = "macos"))
}

enum AutoMirrorCandidateOutcome {
    Mirrored { target_conv_id: String },
    Skipped,
    Failed(String),
}

fn has_configured_default_remote(paths: &HumaPaths) -> bool {
    paths
        .config_path
        .is_file()
        .then(|| read_json_object(&paths.config_path).ok())
        .flatten()
        .and_then(|root| {
            root.get("defaultRemote")
                .and_then(Value::as_str)
                .map(|s| !s.trim().is_empty())
        })
        .unwrap_or(false)
}

fn is_safe_conv_id_segment(raw: &str) -> bool {
    !raw.is_empty()
        && !raw.starts_with('.')
        && !raw.contains("..")
        && raw
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// Priority tier for `run_auto_mirror_pass_with_progress`:
/// 0 = fast text-native harnesses, 1 = Desktop `antigravity`, 2 = `agy-cli`, 3 = any other binary.
fn auto_mirror_harness_priority(slug: &str) -> u8 {
    if !requires_native_binary_mirror(slug) {
        0
    } else if slug == "antigravity" {
        1
    } else if slug == "agy-cli" {
        2
    } else {
        3
    }
}

/// RAII guard guaranteeing a final `AutoMirrorProgressEvent { active: false, .. }` is emitted
/// for every harness pass that emitted a start event, even on early return or panic.
struct AutoMirrorProgressGuard {
    cb: Option<AutoMirrorProgressCallback>,
    harness: String,
    completed: usize,
    total: usize,
    mirrored: usize,
    finished: bool,
}

impl AutoMirrorProgressGuard {
    fn emit_finish(&mut self) {
        if !self.finished {
            self.finished = true;
            if let Some(ref cb) = self.cb {
                cb(AutoMirrorProgressEvent {
                    harness: self.harness.clone(),
                    completed: self.completed,
                    total: self.total,
                    mirrored: self.mirrored,
                    active: false,
                });
            }
        }
    }

    fn finish(mut self) {
        self.emit_finish();
    }
}

impl Drop for AutoMirrorProgressGuard {
    fn drop(&mut self) {
        self.emit_finish();
    }
}

/// Returns `true` if `agyhub_summaries_proto.pb` is missing, unreadable, or lacks any of the
/// supplied non-stub mirrored conversation IDs.
fn antigravity_proto_missing_any_ids(base_dir: &Path, conversation_ids: &[&str]) -> bool {
    if conversation_ids.is_empty() {
        return false;
    }
    let proto_path = base_dir.join(huma_adapters::DESKTOP_SUMMARIES_PROTO_FILENAME);
    let Ok(bytes) = fs::read(&proto_path) else {
        return true;
    };
    let Ok(existing_ids) =
        huma_adapters::tier1::antigravity::proto_wire::list_summaries_state_conversation_ids(&bytes)
    else {
        return true;
    };
    let existing_set: HashSet<&str> = existing_ids.iter().map(String::as_str).collect();
    conversation_ids
        .iter()
        .any(|id| !existing_set.contains(*id))
}

fn resolve_antigravity_cli_dir(env: &AdapterEnv) -> PathBuf {
    if let Some(custom) = env.env_var("ANTIGRAVITY_CLI_HOME") {
        huma_adapters::generic::utils::resolve_path_lexical(env, custom)
    } else {
        env.home_dir.join(".gemini").join("antigravity-cli")
    }
}

fn is_path_overlapping_desktop_antigravity(
    env: &AdapterEnv,
    cli_dir: &Path,
    desktop_dir: &Path,
    insiders_dir: &Path,
) -> bool {
    let cli_norm = huma_adapters::generic::utils::resolve_path_lexical(env, cli_dir);
    let cli_canon = fs::canonicalize(&cli_norm).unwrap_or_else(|_| cli_norm.clone());
    for protected in [desktop_dir, insiders_dir] {
        let prot_norm = huma_adapters::generic::utils::resolve_path_lexical(env, protected);
        let prot_canon = fs::canonicalize(&prot_norm).unwrap_or_else(|_| prot_norm.clone());
        if cli_norm == prot_norm
            || cli_canon == prot_canon
            || cli_norm.starts_with(&prot_norm)
            || cli_canon.starts_with(&prot_canon)
            || prot_norm.starts_with(&cli_norm)
            || prot_canon.starts_with(&cli_canon)
        {
            return true;
        }
    }
    false
}

fn has_modified_encrypted_pb_only(
    roots: &[PathBuf],
    conv_id: &str,
    rec: &AutoMirrorRecord,
) -> bool {
    if rec.target_turn_count != 0 {
        return false;
    }
    let Some(prev_ms) = rec.target_file_mtime_ms else {
        return false;
    };
    let has_db = roots
        .iter()
        .any(|r| r.join("conversations").join(format!("{conv_id}.db")).is_file());
    if has_db {
        return false;
    }
    roots.iter().any(|r| {
        let pb = r.join("conversations").join(format!("{conv_id}.pb"));
        file_mtime_ms(&pb).is_some_and(|cur_ms| cur_ms > prev_ms)
    })
}

struct VerifiedBrainRemovalPlan {
    canon_conv: PathBuf,
    files: Vec<PathBuf>,
    dirs: Vec<PathBuf>,
}

/// Pre-validates `<root>/brain/<conv_id>/` strictly without following symlinks.
///
/// Returns:
/// - `Ok(None)` when `<root>/brain/<conv_id>` does not exist.
/// - `Ok(Some(plan))` when every descendant is a non-symlink regular file or directory whose
///   canonical path stays strictly under `<canon_root>/brain/<conv_id>` (`!= <canon_root>/brain`).
/// - `Err(())` if `brain/`, `brain/<conv_id>`, or any descendant is a symlink, special file,
///   unreadable, deeper than `MAX_BRAIN_DEPTH`, or escapes `<canon_root>/brain`.
fn collect_verified_brain_dir_entries(
    canon_root: &Path,
    root: &Path,
    conv_id: &str,
) -> Result<Option<VerifiedBrainRemovalPlan>, ()> {
    const MAX_BRAIN_DEPTH: usize = 32;
    let brain_root = root.join("brain");
    let brain_conv_dir = brain_root.join(conv_id);
    let conv_meta = match fs::symlink_metadata(&brain_conv_dir) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(()),
    };
    let brain_root_meta = fs::symlink_metadata(&brain_root).map_err(|_| ())?;
    if !brain_root_meta.file_type().is_dir() || !conv_meta.file_type().is_dir() {
        return Err(());
    }
    let canon_brain = fs::canonicalize(&brain_root).map_err(|_| ())?;
    if !canon_brain.starts_with(canon_root) || canon_brain == canon_root {
        return Err(());
    }
    let canon_conv = fs::canonicalize(&brain_conv_dir).map_err(|_| ())?;
    if !canon_conv.starts_with(&canon_brain) || canon_conv == canon_brain {
        return Err(());
    }

    let mut files: Vec<PathBuf> = Vec::new();
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut stack: Vec<(PathBuf, usize)> = vec![(brain_conv_dir, 0)];

    while let Some((dir, depth)) = stack.pop() {
        if depth > MAX_BRAIN_DEPTH {
            return Err(());
        }
        dirs.push(dir.clone());
        let rd = fs::read_dir(&dir).map_err(|_| ())?;
        for entry in rd {
            let entry = entry.map_err(|_| ())?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path).map_err(|_| ())?;
            let ft = meta.file_type();
            if ft.is_symlink() {
                return Err(());
            }
            if ft.is_dir() {
                let canon_sub = fs::canonicalize(&path).map_err(|_| ())?;
                if !canon_sub.starts_with(&canon_conv) {
                    return Err(());
                }
                stack.push((path, depth + 1));
            } else if ft.is_file() {
                let canon_file = fs::canonicalize(&path).map_err(|_| ())?;
                if !canon_file.starts_with(&canon_conv) {
                    return Err(());
                }
                files.push(path);
            } else {
                return Err(());
            }
        }
    }

    dirs.sort_by_key(|dir| std::cmp::Reverse(dir.components().count()));
    Ok(Some(VerifiedBrainRemovalPlan {
        canon_conv,
        files,
        dirs,
    }))
}

/// Removes regular conversation files strictly owned by `root` for `conv_id`:
/// `conversations/<conv_id>.{db,pb}` (+ `.db-wal`/`.db-shm`), `annotations/<conv_id>.pbtxt`,
/// and `brain/<conv_id>/` (preventing echo-loop re-ingestion of leftover `transcript.jsonl`).
///
/// Pre-validates ALL targets (including recursive non-symlink validation of `brain/<conv_id>/`)
/// BEFORE unlinking any file. Returns `Ok((freed_bytes, had_any_file))` or `Err(())` on any
/// symlink, traversal, unexpected entry, or removal failure.
fn remove_antigravity_conv_files_in_root(root: &Path, conv_id: &str) -> Result<(u64, bool), ()> {
    let Ok(canon_root) = fs::canonicalize(root) else {
        return Ok((0, false));
    };
    let conv_dir = root.join("conversations");
    let ann_dir = root.join("annotations");

    // Phase 1: pre-validate every target before unlinking anything.
    let mut primary_files: Vec<(PathBuf, bool, u64)> = Vec::new();
    for ext in ["db", "pb"] {
        let path = conv_dir.join(format!("{conv_id}.{ext}"));
        let meta = match fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(()),
        };
        if !meta.file_type().is_file() {
            return Err(());
        }
        let canon_file = fs::canonicalize(&path).map_err(|_| ())?;
        if !canon_file.starts_with(&canon_root) {
            return Err(());
        }
        primary_files.push((path, ext == "db", meta.len()));
    }

    let ann_path = ann_dir.join(format!("{conv_id}.pbtxt"));
    let ann_present = match fs::symlink_metadata(&ann_path) {
        Ok(meta) => {
            if !meta.file_type().is_file() {
                return Err(());
            }
            let canon_ann = fs::canonicalize(&ann_path).map_err(|_| ())?;
            if !canon_ann.starts_with(&canon_root) {
                return Err(());
            }
            true
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => return Err(()),
    };

    let brain_plan = collect_verified_brain_dir_entries(&canon_root, root, conv_id)?;

    // Phase 2: remove validated files and empty brain directories bottom-up.
    let mut freed = 0u64;
    let had_any = !primary_files.is_empty() || ann_present || brain_plan.is_some();

    for (path, is_db, len) in primary_files {
        fs::remove_file(&path).map_err(|_| ())?;
        freed = freed.saturating_add(len);

        if is_db {
            for suffix in ["-wal", "-shm"] {
                let mut os = path.as_os_str().to_os_string();
                os.push(suffix);
                let sidecar = PathBuf::from(os);
                if let Some(side_len) = remove_verified_regular_file(&canon_root, &sidecar) {
                    freed = freed.saturating_add(side_len);
                }
            }
        }
    }

    if ann_present {
        if let Some(ann_len) = remove_verified_regular_file(&canon_root, &ann_path) {
            freed = freed.saturating_add(ann_len);
        }
    }

    if let Some(plan) = brain_plan {
        for file_path in plan.files {
            let file_len = remove_verified_regular_file(&plan.canon_conv, &file_path).ok_or(())?;
            freed = freed.saturating_add(file_len);
        }
        for dir_path in plan.dirs {
            let _ = fs::remove_dir(&dir_path);
        }
    }

    Ok((freed, had_any))
}

fn remove_verified_regular_file(canon_root: &Path, path: &Path) -> Option<u64> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() {
        return None;
    }
    let canon_file = fs::canonicalize(path).ok()?;
    if !canon_file.starts_with(canon_root) {
        return None;
    }
    let len = meta.len();
    fs::remove_file(path).ok()?;
    Some(len)
}

fn is_single_file_clear_harness(slug: &str) -> bool {
    matches!(
        slug,
        "claude-code"
            | "codex"
            | "pi"
            | "gemini-cli"
            | "omp"
            | "stepcode"
            | "qoder"
            | "qoder-cn"
            | "codebuddy"
            | "workbuddy-ai"
    )
}

fn resolve_single_file_mirror_roots(env: &AdapterEnv, slug: &str) -> Vec<PathBuf> {
    let resolve = |raw: String| huma_adapters::generic::utils::resolve_path_lexical(env, raw);
    match slug {
        "claude-code" => {
            let base = env
                .env_var("CLAUDE_CONFIG_DIR")
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".claude"));
            vec![base.join("projects")]
        }
        "qoder" => {
            let base = env
                .env_var("QODER_CONFIG_DIR")
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".qoder"));
            vec![base.join("projects")]
        }
        "qoder-cn" => {
            let base = env
                .env_var("QODERCN_CONFIG_DIR")
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".qoder-cn"));
            vec![base.join("projects")]
        }
        "codebuddy" => {
            let base = env
                .env_var("CODEBUDDY_CONFIG_DIR")
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".codebuddy"));
            vec![base.join("projects")]
        }
        "workbuddy-ai" => {
            let base = env
                .env_var("WORKBUDDY_AI_CONFIG_DIR")
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".workbuddy-ai"));
            vec![base.join("projects")]
        }
        "pi" => {
            let agent_dir = env
                .env_var("PI_CODING_AGENT_DIR")
                .or_else(|| env.env_var("PI_AGENT_DIR"))
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".pi").join("agent"));
            vec![agent_dir.join("sessions")]
        }
        "omp" => {
            let omp_dir = env
                .env_var("OMP_HOME")
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".omp"));
            let xdg_data = env
                .env_var("XDG_DATA_HOME")
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".local").join("share"));
            let mut roots = vec![
                omp_dir.join("agent").join("sessions"),
                xdg_data.join("omp").join("sessions"),
            ];
            let profiles_dir = omp_dir.join("profiles");
            if !env.is_tcc_protected(&profiles_dir) {
                if let Ok(rd) = fs::read_dir(&profiles_dir) {
                    for entry in rd.flatten() {
                        let p = entry.path().join("agent").join("sessions");
                        if p.is_dir() {
                            roots.push(p);
                        }
                    }
                }
            }
            roots
        }
        "stepcode" => {
            let mut roots = Vec::new();
            if let Some(custom) = env.env_var("STEP_CODING_AGENT_DIR").map(resolve) {
                roots.push(custom.join("sessions"));
            }
            roots.push(env.home_dir.join(".stepcode").join("agent").join("sessions"));
            roots
        }
        "codex" => {
            let base = env
                .env_var("CODEX_HOME")
                .map(resolve)
                .unwrap_or_else(|| env.home_dir.join(".codex"));
            vec![base.join("sessions")]
        }
        // Strictly restrict `gemini-cli` to `.gemini/tmp/` (NEVER `.gemini/`, which hosts Antigravity!).
        // Matches `GeminiCliAdapter::resolve_dirs`: `GEMINI_CLI_HOME` points to the home root
        // containing `.gemini/tmp/`.
        "gemini-cli" => {
            let base = env
                .env_var("GEMINI_CLI_HOME")
                .map(|raw| resolve(raw).join(".gemini"))
                .unwrap_or_else(|| env.home_dir.join(".gemini"));
            vec![base.join("tmp")]
        }
        _ => Vec::new(),
    }
}

fn match_single_file_target_id(
    slug: &str,
    path: &Path,
    target_ids: &HashSet<String>,
) -> Option<String> {
    let ext = path.extension().and_then(|e| e.to_str())?;
    let stem = path.file_stem().and_then(|s| s.to_str())?;
    match slug {
        "claude-code" | "qoder" | "qoder-cn" | "codebuddy" | "workbuddy-ai" => {
            if ext.eq_ignore_ascii_case("jsonl") && target_ids.contains(stem) {
                return Some(stem.to_string());
            }
            None
        }
        "pi" | "omp" | "stepcode" => {
            if !ext.eq_ignore_ascii_case("jsonl") {
                return None;
            }
            if target_ids.contains(stem) {
                return Some(stem.to_string());
            }
            if let Some((_, suffix)) = stem.rsplit_once('_') {
                if target_ids.contains(suffix) {
                    return Some(suffix.to_string());
                }
            }
            for id in target_ids {
                if stem.len() > id.len()
                    && stem.ends_with(id.as_str())
                    && stem.as_bytes()[stem.len() - id.len() - 1] == b'_'
                {
                    return Some(id.clone());
                }
            }
            None
        }
        "codex" => {
            if !ext.eq_ignore_ascii_case("jsonl") {
                return None;
            }
            if target_ids.contains(stem) {
                return Some(stem.to_string());
            }
            if stem.starts_with("rollout-") {
                for id in target_ids {
                    if stem.len() > id.len()
                        && stem.ends_with(id.as_str())
                        && stem.as_bytes()[stem.len() - id.len() - 1] == b'-'
                    {
                        return Some(id.clone());
                    }
                }
            }
            None
        }
        "gemini-cli" => {
            if !ext.eq_ignore_ascii_case("json") && !ext.eq_ignore_ascii_case("jsonl") {
                return None;
            }
            let in_chats = path
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|n| n.to_str())
                == Some("chats");
            if !in_chats {
                return None;
            }
            let rest = stem.strip_prefix("session-")?;
            if target_ids.contains(rest) {
                return Some(rest.to_string());
            }
            for id in target_ids {
                if rest.len() > id.len()
                    && rest.ends_with(id.as_str())
                    && rest.as_bytes()[rest.len() - id.len() - 1] == b'-'
                {
                    return Some(id.clone());
                }
            }
            None
        }
        _ => None,
    }
}

fn build_single_file_mirror_index(
    env: &AdapterEnv,
    slug: &str,
    target_ids: &HashSet<String>,
) -> HashMap<String, Vec<(PathBuf, PathBuf)>> {
    let mut index: HashMap<String, Vec<(PathBuf, PathBuf)>> = HashMap::new();
    if target_ids.is_empty() {
        return index;
    }
    let mut seen_canon_roots: HashSet<PathBuf> = HashSet::new();
    let mut seen_canon_files: HashSet<PathBuf> = HashSet::new();
    const MAX_WALK_DEPTH: usize = 6;

    for root in resolve_single_file_mirror_roots(env, slug) {
        if env.is_tcc_protected(&root) || !root.is_dir() {
            continue;
        }
        let Ok(canon_root) = fs::canonicalize(&root) else {
            continue;
        };
        if !seen_canon_roots.insert(canon_root.clone()) {
            continue;
        }
        let mut stack: Vec<(PathBuf, usize)> = vec![(root, 0)];
        while let Some((dir, depth)) = stack.pop() {
            if depth > MAX_WALK_DEPTH || env.is_tcc_protected(&dir) {
                continue;
            }
            let Ok(rd) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in rd.flatten() {
                let path = entry.path();
                let Ok(meta) = fs::symlink_metadata(&path) else {
                    continue;
                };
                if meta.file_type().is_symlink() {
                    continue;
                }
                if meta.file_type().is_dir() {
                    if depth < MAX_WALK_DEPTH {
                        stack.push((path, depth + 1));
                    }
                    continue;
                }
                if !meta.file_type().is_file() {
                    continue;
                }
                if let Some(matched_id) = match_single_file_target_id(slug, &path, target_ids) {
                    if let Ok(canon_file) = fs::canonicalize(&path) {
                        if canon_file.starts_with(&canon_root)
                            && seen_canon_files.insert(canon_file)
                        {
                            index
                                .entry(matched_id)
                                .or_default()
                                .push((canon_root.clone(), path));
                        }
                    }
                }
            }
        }
    }
    index
}

fn build_kimi_session_dir_index(
    env: &AdapterEnv,
    target_ids: &HashSet<String>,
) -> HashMap<String, Vec<(PathBuf, PathBuf)>> {
    let mut index: HashMap<String, Vec<(PathBuf, PathBuf)>> = HashMap::new();
    if target_ids.is_empty() {
        return index;
    }
    let kimi_dir = env
        .env_var("KIMI_SHARE_DIR")
        .or_else(|| env.env_var("KIMI_HOME"))
        .or_else(|| env.env_var("KIMI_CODE_HOME"))
        .map(|s| huma_adapters::generic::utils::resolve_path_lexical(env, s))
        .unwrap_or_else(|| env.home_dir.join(".kimi"));
    let sessions_dir = kimi_dir.join("sessions");
    if env.is_tcc_protected(&sessions_dir) || !sessions_dir.is_dir() {
        return index;
    }
    let Ok(canon_root) = fs::canonicalize(&sessions_dir) else {
        return index;
    };
    let Ok(work_dirs) = fs::read_dir(&sessions_dir) else {
        return index;
    };
    for wd in work_dirs.flatten() {
        let wd_path = wd.path();
        let Ok(wd_meta) = fs::symlink_metadata(&wd_path) else {
            continue;
        };
        if !wd_meta.file_type().is_dir() {
            continue;
        }
        let Ok(sess_dirs) = fs::read_dir(&wd_path) else {
            continue;
        };
        for sd in sess_dirs.flatten() {
            let sd_path = sd.path();
            let Ok(sd_meta) = fs::symlink_metadata(&sd_path) else {
                continue;
            };
            if !sd_meta.file_type().is_dir() {
                continue;
            }
            let Some(name) = sd_path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if target_ids.contains(name) {
                if let Ok(canon_sd) = fs::canonicalize(&sd_path) {
                    if canon_sd.starts_with(&canon_root) {
                        index
                            .entry(name.to_string())
                            .or_default()
                            .push((canon_root.clone(), sd_path));
                    }
                }
            }
        }
    }
    index
}

fn remove_verified_kimi_session_dir(canon_root: &Path, session_dir: &Path) -> Option<u64> {
    let canon_dir = fs::canonicalize(session_dir).ok()?;
    if !canon_dir.starts_with(canon_root) || canon_dir == canon_root {
        return None;
    }
    let rd = fs::read_dir(session_dir).ok()?;
    let mut files_to_remove: Vec<PathBuf> = Vec::new();
    for entry in rd.flatten() {
        let path = entry.path();
        let meta = fs::symlink_metadata(&path).ok()?;
        if !meta.file_type().is_file() {
            // Unexpected subdirectory or symlink inside session dir -> fail safely.
            return None;
        }
        let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
        if !matches!(ext, "jsonl" | "json" | "md") {
            return None;
        }
        files_to_remove.push(path);
    }
    if files_to_remove.is_empty() {
        return None;
    }
    let mut freed = 0u64;
    for path in files_to_remove {
        let len = remove_verified_regular_file(canon_root, &path)?;
        freed = freed.saturating_add(len);
    }
    let _ = fs::remove_dir(session_dir);
    Some(freed)
}

fn resolve_candidate_source_conv_id(head: &SessionHead, session: &Session) -> Option<String> {
    head.source_conversation_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            session
                .origin_conversation_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(ToString::to_string)
}

fn is_conv_id_present_in_desktop_antigravity(
    db: &V2Database,
    env: &AdapterEnv,
    antigravity_mirrored_ids: &HashSet<String>,
    conv_id: &str,
) -> bool {
    let trimmed = conv_id.trim();
    if trimmed.is_empty() {
        return false;
    }
    antigravity_mirrored_ids.contains(trimmed)
        || db
            .find_auto_mirror_by_target_conv("antigravity", trimmed)
            .ok()
            .flatten()
            .is_some()
        || binary_mirror_local_mtime_ms(env, HarnessId::Antigravity, trimmed).is_some()
}

/// Prevents `agy-cli` auto-mirror from writing any conversation that already exists in Desktop
/// `antigravity` (`auto_mirror_records` or `<antigravity_home>/conversations/<id>.{db,pb}`),
/// avoiding Antigravity Desktop 2.38.0 LS's CLI auto-import clobber.
fn should_skip_agy_cli_desktop_overlap(
    db: &V2Database,
    env: &AdapterEnv,
    antigravity_mirrored_ids: &HashSet<String>,
    same_family: &[&str],
    cand: &AutoMirrorCandidate,
    head: &SessionHead,
    session: &Session,
) -> bool {
    if head.harness == HarnessId::Antigravity {
        return true;
    }
    if db
        .get_auto_mirror_record_for_session_head("antigravity", &cand.session_id, &cand.head_id)
        .ok()
        .flatten()
        .is_some()
    {
        return true;
    }
    for id in [
        head.source_conversation_id.as_deref(),
        session.origin_conversation_id.as_deref(),
        cand.existing_target_conversation_id.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if is_conv_id_present_in_desktop_antigravity(db, env, antigravity_mirrored_ids, id) {
            return true;
        }
    }
    if cand.existing_target_conversation_id.is_none() {
        let is_same_family = same_family.contains(&cand.source_harness.as_str());
        if let Ok(derived_id) =
            derive_auto_mirror_conv_id(db, HarnessId::AgyCli, head, is_same_family)
        {
            if is_conv_id_present_in_desktop_antigravity(
                db,
                env,
                antigravity_mirrored_ids,
                &derived_id,
            ) {
                return true;
            }
        }
    }
    false
}

/// Computes a deterministic, collision-free conversation ID for an auto-mirrored target
/// WITHOUT mutating `local_head_bindings` prior to a successful restore.
///
/// Includes `(session_id, head_id, target_harness)` in the UUIDv5 derivation so two distinct
/// sessions sharing the same default `head_id` (`<device>:<harness>:main`) NEVER collide.
fn derive_auto_mirror_conv_id(
    db: &V2Database,
    target_harness: HarnessId,
    head: &SessionHead,
    is_same_family: bool,
) -> IpcResult<String> {
    if is_same_family {
        if let Some(src) = head
            .source_conversation_id
            .as_deref()
            .map(str::trim)
            .filter(|s| is_safe_conv_id_segment(s))
        {
            match db.find_binding(target_harness, src).map_err(map_core_err)? {
                None => return Ok(src.to_string()),
                Some(b) if b.session_id == head.session_id && b.head_id == head.head_id => {
                    return Ok(src.to_string());
                }
                Some(_) => {}
            }
        }
    }

    let seed = format!(
        "auto-mirror:{}:{}:{}",
        head.session_id,
        head.head_id.as_str(),
        target_harness.as_str()
    );
    Ok(derive_fork_conversation_uuid(seed).to_string())
}

fn file_mtime_ms(path: &Path) -> Option<i64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let dur = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some(dur.as_millis() as i64)
}

/// Returns the latest filesystem mtime (Unix ms) among local `.db`/`.pb` conversation files
/// for `antigravity` or `agy-cli` (used as an extra modification guard when plaintext turn
/// count is 0, e.g. encrypted `.pb` conversations).
fn binary_mirror_local_mtime_ms(
    env: &AdapterEnv,
    target_harness: HarnessId,
    conv_id: &str,
) -> Option<i64> {
    if !is_safe_conv_id_segment(conv_id) {
        return None;
    }
    let candidate_roots: Vec<PathBuf> = match target_harness {
        HarnessId::Antigravity => vec![
            env.home_dir.join(".gemini").join("antigravity"),
            env.home_dir.join(".gemini").join("antigravity-insiders"),
        ],
        HarnessId::AgyCli => vec![resolve_antigravity_cli_dir(env)],
        _ => return None,
    };

    let mut latest: Option<i64> = None;
    for root in candidate_roots {
        let conv_dir = root.join("conversations");
        if env.is_tcc_protected(&conv_dir) {
            continue;
        }
        for ext in ["db", "pb"] {
            let file = conv_dir.join(format!("{conv_id}.{ext}"));
            if let Some(ms) = file_mtime_ms(&file) {
                latest = Some(latest.map_or(ms, |prev| prev.max(ms)));
            }
        }
    }
    latest
}

fn resolve_live_session_project_identity(
    live: &LiveSessionSummary,
    resolve_opts: &ResolveProjectOptions,
    identity_cache: &mut HashMap<Option<String>, ProjectIdentity>,
    antigravity_project_names: &HashMap<String, String>,
) -> ProjectIdentity {
    let base = identity_cache
        .entry(live.project_path.clone())
        .or_insert_with(|| {
            resolve_project_identity_with_options(live.project_path.as_deref(), resolve_opts)
        })
        .clone();

    if base.project_id.is_global()
        && matches!(live.harness, HarnessId::Antigravity | HarnessId::AgyCli)
    {
        if let Some(hpid) = live
            .harness_project_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "outside-of-project")
        {
            let name = antigravity_project_names.get(hpid).map(String::as_str);
            return resolve_harness_logical_project_identity("antigravity", hpid, name);
        }
    }

    base
}

fn project_to_identity(project: &Project, root_path: Option<String>) -> ProjectIdentity {
    ProjectIdentity {
        project_id: project.project_id.clone(),
        name: project.name.clone(),
        kind: project.kind,
        root_path,
        git_root_commit: project.git_root_commit.clone(),
        git_remote_url: project.git_remote_url.clone(),
        raw_git_remote_url: None,
        code_commit_sha: None,
        code_branch: None,
    }
}
