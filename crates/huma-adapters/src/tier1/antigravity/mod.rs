//! Tier 1 Adapter #1: `antigravity` (Antigravity Desktop / Insiders).
//!
//! Features:
//! - Dual-channel `~/.gemini/antigravity` + `~/.gemini/antigravity-insiders` dedup by latest activity mtime
//! - Strict read-only `conversation_summaries.db` (12-col legacy + 21-col Antigravity 2.36) with WAL fallback
//! - Lossless Protobuf wire encoder/decoder (`proto_wire.rs`) preserving unknown fields verbatim
//! - `transcript.jsonl` + `transcript_full.jsonl` hydration + triaged `brain/<id>` user artifacts
//! - Clean `.db` (`VACUUM INTO`) / `.pb` / `annotations.pbtxt` / `raw_summary.pb` native mirrors
//! - Full native restore with Machine B `projectId` + workspace URI remapping + v2 multi-head `target_conversation_id` coexistence

pub mod native_mirror;
pub mod proto_wire;
pub mod summary_db;
pub mod transcript;

pub use native_mirror::{
    is_antigravity_language_server_running, prune_antigravity_summary_entries,
    read_antigravity_sqlite_step_count, read_antigravity_sqlite_step_count_from_bytes,
    reconcile_antigravity_mirrored_summaries, reconcile_antigravity_mirrored_summaries_full,
    reconcile_antigravity_mirrored_summaries_full_in_dirs,
    reconcile_antigravity_mirrored_summaries_full_with_options,
    reconcile_antigravity_mirrored_summaries_in_dir,
    reconcile_antigravity_mirrored_summaries_with_options, AntigravityProtoReconcileReport,
    AntigravityReconcileInput, CLI_SUMMARIES_PROTO_FILENAME, DESKTOP_SUMMARIES_PROTO_FILENAME,
};

pub use summary_db::{read_antigravity_config_project_names, read_antigravity_project_names};

/// Collects Antigravity logical project display names (`project_id -> name`) across
/// `~/.gemini/config/projects/*.json` (authoritative, real-time) and falls back to
/// `conversation_summaries.db` (`conversations_fts`) across Antigravity Desktop and CLI.
pub fn resolve_antigravity_project_name_map(env: &AdapterEnv) -> HashMap<String, String> {
    let mut merged = HashMap::new();
    let gemini_dir = env.home_dir.join(".gemini");
    if !env.is_tcc_protected(&gemini_dir) && gemini_dir.is_dir() {
        for (pid, name) in read_antigravity_config_project_names(&gemini_dir) {
            merged.insert(pid, name);
        }
    }
    let mut dirs = AntigravityAdapter::new().base_dirs(env);
    let cli_dir = crate::tier1::agy_cli::AgyCliAdapter::new().resolve_dir(env);
    if !dirs.iter().any(|d| d == &cli_dir) {
        dirs.push(cli_dir);
    }
    for dir in dirs {
        if env.is_tcc_protected(&dir) || !dir.is_dir() {
            continue;
        }
        for (pid, name) in read_antigravity_project_names(&dir) {
            merged.entry(pid).or_insert(name);
        }
    }
    merged
}

use crate::error::{AdapterError, AdapterResult};
use crate::generic::handoff::create_handoff_restore;
use crate::generic::triage::ResolvedTriagePolicy;
use crate::generic::utils::{
    any_path_matches_project, derive_session_title, filter_turns_since_step, is_safe_path_segment,
    now_iso, parse_timestamp_ms, resolve_path_lexical, safe_stat_mtime_ms, shell_quote_double,
};
use crate::tier1::antigravity::native_mirror::{
    collect_antigravity_native_mirror, find_artifact_by_paths, restore_antigravity_native_mirror,
    AGY_CLI_NATIVE_DB_KEY, AGY_CLI_NATIVE_PB_KEY, ANTIGRAVITY_NATIVE_DB_KEY,
    ANTIGRAVITY_NATIVE_PB_KEY,
};
use crate::tier1::antigravity::summary_db::{
    list_brain_conversation_dirs, read_antigravity_summaries, AntigravitySummaryRow,
    BrainConversationDir,
};
use crate::tier1::antigravity::transcript::{
    collect_antigravity_artifacts, parse_antigravity_transcript_files,
    synthesize_antigravity_context,
};
use crate::types::{
    AdapterEnv, ExportOptions, ExportedSession, HarnessAdapter, HarnessDetection,
    HydratedHeadSnapshot, ListFilter, LiveSessionSummary, RestoreMode, RestoreOptions,
    RestoreResult,
};
use chrono::{SecondsFormat, TimeZone, Utc};
use huma_core::ids::HarnessId;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

#[derive(serde::Deserialize)]
struct TranscriptUserInputProbe {
    #[serde(rename = "type", default)]
    entry_type: Option<String>,
    #[serde(default)]
    source: Option<String>,
}

fn contains_ascii_ignore_case(haystack: &[u8], needle_lower: &[u8]) -> bool {
    if needle_lower.is_empty() || haystack.len() < needle_lower.len() {
        return false;
    }
    haystack
        .windows(needle_lower.len())
        .any(|win| win.eq_ignore_ascii_case(needle_lower))
}

/// Fast streaming scan checking whether an Antigravity / `agy-cli` transcript JSONL file
/// contains at least one real `USER_INPUT` / `USER_EXPLICIT` entry (returns `false` for
/// spawning swarm workers / subagents containing only `SYSTEM_MESSAGE` / planner tool traffic).
/// Reuses a single byte buffer so malformed or non-UTF-8 lines never abort scanning and avoids
/// per-line `serde_json::Value` DOM allocation on large transcripts.
pub(crate) fn transcript_has_user_input(transcript_path: &Path) -> bool {
    let Ok(file) = fs::File::open(transcript_path) else {
        return false;
    };
    let mut reader = BufReader::new(file);
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => break,
        }
        if !contains_ascii_ignore_case(&buf, b"user_input")
            && !contains_ascii_ignore_case(&buf, b"user_explicit")
        {
            continue;
        }
        let Ok(raw) = std::str::from_utf8(&buf) else {
            continue;
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(probe) = serde_json::from_str::<TranscriptUserInputProbe>(trimmed) else {
            continue;
        };
        let is_user_input = probe
            .entry_type
            .as_deref()
            .is_some_and(|t| t.trim().eq_ignore_ascii_case("USER_INPUT"));
        let is_user_explicit = probe
            .source
            .as_deref()
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("USER_EXPLICIT"));
        if is_user_input || is_user_explicit {
            return true;
        }
    }
    false
}

#[derive(Debug, Clone, Default)]
pub struct AntigravityAdapter {
    pub antigravity_dir_override: Option<PathBuf>,
    pub insiders_dir_override: Option<PathBuf>,
}

impl AntigravityAdapter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_dirs(antigravity_dir: PathBuf, insiders_dir: Option<PathBuf>) -> Self {
        Self {
            antigravity_dir_override: Some(antigravity_dir),
            insiders_dir_override: insiders_dir,
        }
    }

    pub fn resolve_dirs(&self, env: &AdapterEnv) -> (PathBuf, PathBuf) {
        let stable = self
            .antigravity_dir_override
            .clone()
            .unwrap_or_else(|| env.home_dir.join(".gemini").join("antigravity"));
        let insiders = self.insiders_dir_override.clone().unwrap_or_else(|| {
            if let Some(ref custom) = self.antigravity_dir_override {
                custom
                    .parent()
                    .map(|p| p.join("antigravity-insiders"))
                    .unwrap_or_else(|| env.home_dir.join(".gemini").join("antigravity-insiders"))
            } else {
                env.home_dir.join(".gemini").join("antigravity-insiders")
            }
        });
        (stable, insiders)
    }

    fn base_dirs(&self, env: &AdapterEnv) -> Vec<PathBuf> {
        let (stable, insiders) = self.resolve_dirs(env);
        let mut dirs = vec![stable.clone()];
        if resolve_path_lexical(env, &insiders) != resolve_path_lexical(env, &stable) {
            dirs.push(insiders);
        }
        dirs
    }

    /// Resolves which Antigravity root (`antigravity` vs `antigravity-insiders`) stores
    /// `conversation_id`, preferring whichever channel has the newer activity mtime.
    pub fn resolve_conversation_base_dir(
        &self,
        env: &AdapterEnv,
        conversation_id: &str,
    ) -> PathBuf {
        let (stable, _) = self.resolve_dirs(env);
        if !is_safe_path_segment(conversation_id) {
            return stable;
        }

        let mut best_dir: Option<PathBuf> = None;
        let mut best_ts_ms: i64 = -1;

        for base_dir in self.base_dirs(env) {
            if env.is_tcc_protected(&base_dir) || !base_dir.exists() {
                continue;
            }
            let brain_conv = base_dir.join("brain").join(conversation_id);
            let conv_db = base_dir
                .join("conversations")
                .join(format!("{conversation_id}.db"));
            let conv_db_wal = base_dir
                .join("conversations")
                .join(format!("{conversation_id}.db-wal"));
            let conv_pb = base_dir
                .join("conversations")
                .join(format!("{conversation_id}.pb"));

            let has_files = brain_conv.exists() || conv_db.is_file() || conv_pb.is_file();
            let db_row = read_antigravity_summaries(&base_dir)
                .into_iter()
                .find(|r| r.conversation_id == conversation_id);
            if !has_files && db_row.is_none() {
                continue;
            }

            let mut ts_ms: i64 = 0;
            if let Some(ref row) = db_row {
                if let Some(parsed) = parse_timestamp_ms(&row.last_modified_time) {
                    ts_ms = ts_ms.max(parsed);
                }
            }

            let candidates = [
                brain_conv.clone(),
                brain_conv.join("transcript.jsonl"),
                brain_conv.join("transcript_full.jsonl"),
                brain_conv
                    .join(".system_generated")
                    .join("logs")
                    .join("transcript.jsonl"),
                brain_conv
                    .join(".system_generated")
                    .join("logs")
                    .join("transcript_full.jsonl"),
                conv_db,
                conv_db_wal,
                conv_pb,
            ];
            for cand in &candidates {
                if let Some(m) = safe_stat_mtime_ms(cand) {
                    ts_ms = ts_ms.max(m);
                }
            }

            if best_dir.is_none() || ts_ms > best_ts_ms {
                best_dir = Some(base_dir);
                best_ts_ms = ts_ms;
            }
        }

        best_dir.unwrap_or(stable)
    }

    fn collect_summaries_from_base_dir(
        &self,
        env: &AdapterEnv,
        base_dir: &Path,
        filter: &ListFilter,
    ) -> Vec<LiveSessionSummary> {
        if env.is_tcc_protected(base_dir) {
            return Vec::new();
        }
        let db_rows = read_antigravity_summaries(base_dir);
        let db_map: HashMap<String, AntigravitySummaryRow> = db_rows
            .into_iter()
            .map(|r| (r.conversation_id.clone(), r))
            .collect();

        let brain_dirs = list_brain_conversation_dirs(base_dir);
        let brain_map: HashMap<String, BrainConversationDir> = brain_dirs
            .into_iter()
            .map(|b| (b.conversation_id.clone(), b))
            .collect();

        let conversations_dir = base_dir.join("conversations");
        let mut conv_file_ids: HashSet<String> = HashSet::new();
        if let Ok(rd) = fs::read_dir(&conversations_dir) {
            for entry in rd.flatten() {
                let Ok(ft) = entry.file_type() else {
                    continue;
                };
                if !ft.is_file() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                if let Some(stem) = name.strip_suffix(".db") {
                    conv_file_ids.insert(stem.to_string());
                } else if let Some(stem) = name.strip_suffix(".pb") {
                    conv_file_ids.insert(stem.to_string());
                }
            }
        }

        let mut all_ids: HashSet<String> = HashSet::new();
        all_ids.extend(db_map.keys().cloned());
        all_ids.extend(brain_map.keys().cloned());
        all_ids.extend(conv_file_ids.iter().cloned());

        let mut summaries = Vec::new();
        for conv_id in all_ids {
            let db_row = db_map.get(&conv_id);
            let brain_info = brain_map.get(&conv_id);
            let has_native_store = conv_file_ids.contains(&conv_id);

            // RC-5 cross-surface guard: skip CLI rows mirrored into Desktop summaries DB
            if let Some(row) = db_row {
                let is_cli_origin = row.source.as_deref() == Some("CORTEX_TRAJECTORY_SOURCE_CLI")
                    || row.app_data_dir.as_deref() == Some("antigravity-cli");
                if is_cli_origin && brain_info.is_none() && !has_native_store {
                    continue;
                }
            }

            // Subagent filter (also closes the live v2 subagent race when `transcript.jsonl` appears
            // on disk before `conversation_summaries.db` records `parent_conversation_id`/`nesting_depth`).
            if !filter.include_subagents {
                if let Some(row) = db_row {
                    if row.nesting_depth > 0 || !row.parent_conversation_id.trim().is_empty() {
                        continue;
                    }
                } else if let Some(tp) = brain_info.and_then(|b| b.transcript_path.as_ref()) {
                    if !transcript_has_user_input(tp) {
                        continue;
                    }
                }
            }

            let has_transcript = brain_info.and_then(|b| b.transcript_path.as_ref()).is_some();
            if let Some(row) = db_row {
                if row.step_count == 0
                    && !has_transcript
                    && row.title.trim().is_empty()
                    && row.preview.trim().is_empty()
                {
                    continue;
                }
            }
            if !has_transcript && !has_native_store && db_row.is_none_or(|r| r.step_count == 0) {
                continue;
            }

            let workspace_paths = db_row
                .map(|r| r.workspace_paths.clone())
                .unwrap_or_default();
            if let Some(ref target_proj) = filter.project_path {
                if workspace_paths.is_empty()
                    || !any_path_matches_project(env, &workspace_paths, target_proj)
                {
                    continue;
                }
            }

            let conv_file_mtime_ms = if has_native_store {
                let candidates = [
                    conversations_dir.join(format!("{conv_id}.db")),
                    conversations_dir.join(format!("{conv_id}.db-wal")),
                    conversations_dir.join(format!("{conv_id}.pb")),
                ];
                candidates.iter().filter_map(|p| safe_stat_mtime_ms(p)).max()
            } else {
                None
            };

            let conv_file_mtime_iso = conv_file_mtime_ms
                .and_then(|ms| Utc.timestamp_millis_opt(ms).single())
                .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Millis, true));

            let updated_at = db_row
                .map(|r| r.last_modified_time.clone())
                .or_else(|| brain_info.map(|b| b.mtime_iso.clone()))
                .or(conv_file_mtime_iso)
                .unwrap_or_else(now_iso);

            let updated_mtime_ms = parse_timestamp_ms(&updated_at).or(conv_file_mtime_ms);
            if let (Some(cutoff), Some(actual)) = (filter.modified_after_ms, updated_mtime_ms) {
                if actual < cutoff {
                    continue;
                }
            }

            let title = derive_session_title(
                &[
                    db_row.map(|r| r.title.as_str()),
                    db_row.map(|r| r.preview.as_str()),
                ],
                "Antigravity",
                &conv_id,
            );

            let harness_project_id = db_row.and_then(|r| {
                let p = r.project_id.trim();
                if p.is_empty() || p == "outside-of-project" {
                    None
                } else {
                    Some(p.to_string())
                }
            });
            let parent_conversation_id = db_row.and_then(|r| {
                let p = r.parent_conversation_id.trim();
                (!p.is_empty()).then(|| p.to_string())
            });

            summaries.push(LiveSessionSummary {
                harness: HarnessId::Antigravity,
                conversation_id: conv_id,
                title,
                project_path: workspace_paths.first().cloned(),
                workspace_paths,
                updated_at,
                updated_mtime_ms,
                step_count: db_row.map(|r| r.step_count),
                status: db_row
                    .map(|r| r.status.clone())
                    .filter(|s| !s.is_empty()),
                harness_project_id,
                parent_conversation_id,
                has_transcript,
                has_native_store,
            });
        }

        summaries
    }
}

#[async_trait::async_trait]
impl HarnessAdapter for AntigravityAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Antigravity
    }

    fn display_name(&self) -> &'static str {
        "Antigravity (Desktop / CLI)"
    }

    async fn detect(&self, env: &AdapterEnv) -> AdapterResult<HarnessDetection> {
        let (stable, insiders) = self.resolve_dirs(env);
        let candidates = [
            stable.join("brain"),
            stable.clone(),
            insiders.join("brain"),
            insiders.join("conversations"),
            insiders.clone(),
        ];

        for cand in candidates {
            if !env.is_tcc_protected(&cand) && cand.exists() {
                return Ok(HarnessDetection {
                    harness: self.id(),
                    display_name: self.display_name().to_string(),
                    detected: true,
                    data_dir: Some(cand),
                    details: None,
                });
            }
        }

        Ok(HarnessDetection {
            harness: self.id(),
            display_name: self.display_name().to_string(),
            detected: false,
            data_dir: None,
            details: None,
        })
    }

    async fn list_sessions(&self, filter: &ListFilter) -> AdapterResult<Vec<LiveSessionSummary>> {
        let env = filter.effective_env();
        let mut by_id: BTreeMap<String, LiveSessionSummary> = BTreeMap::new();

        for base_dir in self.base_dirs(&env) {
            if env.is_tcc_protected(&base_dir) || !base_dir.exists() {
                continue;
            }
            for item in self.collect_summaries_from_base_dir(&env, &base_dir, filter) {
                let replace = match by_id.get(&item.conversation_id) {
                    None => true,
                    Some(prev) => item.updated_at > prev.updated_at,
                };
                if replace {
                    by_id.insert(item.conversation_id.clone(), item);
                }
            }
        }

        let mut summaries: Vec<LiveSessionSummary> = by_id.into_values().collect();
        summaries.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        if let Some(limit) = filter.limit.filter(|&l| l > 0) {
            summaries.truncate(limit);
        }
        Ok(summaries)
    }

    async fn export_session(
        &self,
        conversation_id: &str,
        opts: &ExportOptions,
    ) -> AdapterResult<ExportedSession> {
        if !is_safe_path_segment(conversation_id) {
            return Err(AdapterError::Other(format!(
                "Invalid Antigravity conversation ID \"{conversation_id}\"."
            )));
        }
        let env = opts.effective_env();
        let (stable_dir, insiders_dir) = self.resolve_dirs(&env);
        if self.base_dirs(&env).iter().all(|d| env.is_tcc_protected(d)) {
            return Err(AdapterError::TccProtectedPath {
                path: stable_dir.display().to_string(),
            });
        }
        let base_dir = self.resolve_conversation_base_dir(&env, conversation_id);
        if env.is_tcc_protected(&base_dir) {
            return Err(AdapterError::TccProtectedPath {
                path: base_dir.display().to_string(),
            });
        }
        let brain_conv_dir = base_dir.join("brain").join(conversation_id);
        let conv_db_path = base_dir
            .join("conversations")
            .join(format!("{conversation_id}.db"));
        let conv_pb_path = base_dir
            .join("conversations")
            .join(format!("{conversation_id}.pb"));

        let db_row = read_antigravity_summaries(&base_dir)
            .into_iter()
            .find(|r| r.conversation_id == conversation_id);

        if !brain_conv_dir.exists()
            && db_row.is_none()
            && !conv_db_path.is_file()
            && !conv_pb_path.is_file()
        {
            return Err(AdapterError::ConversationNotFound {
                harness: self.id(),
                conversation_id: conversation_id.to_string(),
            });
        }

        let triage_policy = ResolvedTriagePolicy::from_export_options(opts, &env);
        let transcript = parse_antigravity_transcript_files(
            &brain_conv_dir,
            conversation_id,
            opts,
            HarnessId::Antigravity,
        );
        let user_artifacts = collect_antigravity_artifacts(&brain_conv_dir, &triage_policy);
        let native_mirror = collect_antigravity_native_mirror(
            &base_dir,
            conversation_id,
            db_row.as_ref(),
            &triage_policy,
            opts.include_native_mirror,
        )?;

        let mut artifacts = user_artifacts.clone();
        artifacts.extend(native_mirror);

        let title = derive_session_title(
            &[
                db_row.as_ref().map(|r| r.title.as_str()),
                db_row.as_ref().map(|r| r.preview.as_str()),
                transcript.first_user_prompt.as_deref(),
            ],
            "Antigravity",
            conversation_id,
        );
        let workspace_paths = db_row
            .as_ref()
            .map(|r| r.workspace_paths.clone())
            .unwrap_or_default();
        let project_path = workspace_paths.first().cloned();

        let context_markdown = synthesize_antigravity_context(
            HarnessId::Antigravity,
            &title,
            conversation_id,
            project_path.as_deref(),
            &transcript,
            &user_artifacts,
        );

        let now = now_iso();
        let created_at = transcript
            .first_timestamp
            .or_else(|| db_row.as_ref().map(|r| r.last_modified_time.clone()))
            .unwrap_or_else(|| now.clone());
        let updated_at = db_row
            .as_ref()
            .map(|r| r.last_modified_time.clone())
            .or(transcript.last_timestamp)
            .unwrap_or(now);

        let mut meta_map = Map::new();
        if let Some(ref row) = db_row {
            if !row.project_id.is_empty() {
                meta_map.insert(
                    "antigravityProjectId".to_string(),
                    Value::String(row.project_id.clone()),
                );
            }
            if !row.status.is_empty() {
                meta_map.insert(
                    "antigravityStatus".to_string(),
                    Value::String(row.status.clone()),
                );
            }
        }
        if !transcript.models_used.is_empty() {
            meta_map.insert(
                "modelsUsed".to_string(),
                Value::Array(
                    transcript
                        .models_used
                        .iter()
                        .map(|m| Value::String(m.clone()))
                        .collect(),
                ),
            );
        }
        if resolve_path_lexical(&env, &base_dir) == resolve_path_lexical(&env, &insiders_dir) {
            meta_map.insert(
                "antigravityChannel".to_string(),
                Value::String("insiders".to_string()),
            );
        }

        let turns = filter_turns_since_step(transcript.turns, opts.since_step_index);

        Ok(ExportedSession {
            harness: self.id(),
            conversation_id: conversation_id.to_string(),
            title,
            project_path,
            workspace_paths,
            code_commit_sha: None,
            code_branch: None,
            tags: vec!["antigravity".to_string()],
            created_at,
            updated_at,
            turns,
            artifacts,
            context_markdown: Some(context_markdown),
            metadata: if meta_map.is_empty() {
                None
            } else {
                Some(Value::Object(meta_map))
            },
        })
    }

    async fn restore_head(
        &self,
        snapshot: &HydratedHeadSnapshot,
        opts: &RestoreOptions,
    ) -> AdapterResult<RestoreResult> {
        let env = opts.effective_env();
        let (antigravity_dir, _) = self.resolve_dirs(&env);

        match opts.mode {
            RestoreMode::Native => {
                if env.is_tcc_protected(&antigravity_dir) {
                    return Err(AdapterError::TccProtectedPath {
                        path: antigravity_dir.display().to_string(),
                    });
                }
                restore_antigravity_native_mirror(&env, &antigravity_dir, snapshot, opts)
            }
            RestoreMode::Auto => {
                let has_native_mirror = find_artifact_by_paths(
                    &snapshot.artifacts,
                    &[
                        ANTIGRAVITY_NATIVE_DB_KEY,
                        AGY_CLI_NATIVE_DB_KEY,
                        ANTIGRAVITY_NATIVE_PB_KEY,
                        AGY_CLI_NATIVE_PB_KEY,
                    ],
                )
                .is_some();
                if has_native_mirror {
                    if env.is_tcc_protected(&antigravity_dir) {
                        return Err(AdapterError::TccProtectedPath {
                            path: antigravity_dir.display().to_string(),
                        });
                    }
                    restore_antigravity_native_mirror(&env, &antigravity_dir, snapshot, opts)
                } else {
                    create_handoff_restore(
                        self.id(),
                        self.display_name(),
                        snapshot,
                        opts,
                        Some(|handoff_path: &Path, target_cwd: &Path| {
                            format!(
                                "cd {} && agy -i \"$(cat {})\"",
                                shell_quote_double(&target_cwd.to_string_lossy()),
                                shell_quote_double(&handoff_path.to_string_lossy())
                            )
                        }),
                        None,
                    )
                }
            }
            RestoreMode::Handoff | RestoreMode::AgyCli => {
                let mut res = create_handoff_restore(
                    self.id(),
                    self.display_name(),
                    snapshot,
                    opts,
                    Some(|handoff_path: &Path, target_cwd: &Path| {
                        format!(
                            "cd {} && agy -i \"$(cat {})\"",
                            shell_quote_double(&target_cwd.to_string_lossy()),
                            shell_quote_double(&handoff_path.to_string_lossy())
                        )
                    }),
                    None,
                )?;
                if opts.mode == RestoreMode::AgyCli {
                    res.mode = RestoreMode::AgyCli;
                }
                Ok(res)
            }
            RestoreMode::ConversationService => Err(AdapterError::Unsupported {
                harness: self.id(),
                message: "ConversationService HTTP restore is not available offline; use RestoreMode::Native or RestoreMode::Handoff.".to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use serde_json::json;
    use tempfile::TempDir;

    #[tokio::test]
    async fn list_and_export_skip_subagent_race_empty_stubs_and_fallback_to_preview() {
        let tmp = TempDir::new().unwrap();
        let env = AdapterEnv::with_home(tmp.path());
        let agy_dir = tmp.path().join(".gemini/antigravity");
        fs::create_dir_all(agy_dir.join("conversations")).unwrap();

        // 1. Live v2 subagent race: `db_row == None`, transcript contains ONLY `SYSTEM_MESSAGE`
        //    and swarm board tool call (no `USER_INPUT`) -> MUST be skipped when `!include_subagents`!
        let race_subagent_id = "subrace1-1111-2222-3333-444455556666";
        let race_logs = agy_dir
            .join("brain")
            .join(race_subagent_id)
            .join(".system_generated/logs");
        fs::create_dir_all(&race_logs).unwrap();
        fs::write(
            race_logs.join("transcript.jsonl"),
            format!(
                "{}\n{}\n",
                json!({
                    "step_index": 0,
                    "type": "SYSTEM_MESSAGE",
                    "created_at": "2026-12-05T10:00:00Z",
                    "content": "You are a swarm worker assigned #132"
                }),
                json!({
                    "step_index": 1,
                    "type": "PLANNER_RESPONSE",
                    "created_at": "2026-12-05T10:00:01Z",
                    "content": "",
                    "tool_calls": [{ "name": "read_board", "args": {} }]
                })
            ),
        )
        .unwrap();

        // 2. Real brand-new user conversation racing ahead of `conversation_summaries.db`
        //    (`db_row == None`, has `USER_INPUT`) -> MUST be included!
        let race_user_id = "userrace-1111-2222-3333-444455556666";
        let user_logs = agy_dir
            .join("brain")
            .join(race_user_id)
            .join(".system_generated/logs");
        fs::create_dir_all(&user_logs).unwrap();
        fs::write(
            user_logs.join("transcript.jsonl"),
            format!(
                "{}\n",
                json!({
                    "step_index": 0,
                    "type": "USER_INPUT",
                    "source": "USER_EXPLICIT",
                    "created_at": "2026-12-05T10:01:00Z",
                    "content": "<USER_REQUEST>Build release binary</USER_REQUEST>"
                })
            ),
        )
        .unwrap();

        // 3. Empty 0-step ghost stub (`0001-01-01`, has `.db` file, `step_count=0`, `title=""`, `preview=""`, no transcript) -> SKIP!
        let empty_stub_id = "emptystb-1111-2222-3333-444455556666";
        fs::write(
            agy_dir
                .join("conversations")
                .join(format!("{empty_stub_id}.db")),
            b"stub",
        )
        .unwrap();

        // 4. Empty-title row with real `preview` -> KEEP and recover title from `preview`!
        let preview_id = "preview1-1111-2222-3333-444455556666";
        fs::write(
            agy_dir
                .join("conversations")
                .join(format!("{preview_id}.db")),
            b"stub-with-preview",
        )
        .unwrap();

        {
            let conn = Connection::open(agy_dir.join("conversation_summaries.db")).unwrap();
            conn.execute_batch(
                "CREATE TABLE conversation_summaries (
                    conversation_id TEXT PRIMARY KEY,
                    title TEXT,
                    preview TEXT,
                    step_count INTEGER,
                    last_modified_time DATETIME,
                    workspace_uris TEXT,
                    status TEXT,
                    source TEXT,
                    project_id TEXT,
                    agent_name TEXT,
                    parent_conversation_id TEXT,
                    nesting_depth INTEGER,
                    app_data_dir TEXT
                );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conversation_summaries VALUES (?1, '', '', 0, '0001-01-01 00:00:00+00:00', '', 'IDLE', '', '', '', '', 0, 'antigravity')",
                [empty_stub_id],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conversation_summaries VALUES (?1, '', 'Recover title from summary preview', 0, '2026-12-05T10:02:00Z', '[]', 'IDLE', '', '', '', '', 0, 'antigravity')",
                [preview_id],
            )
            .unwrap();
        }

        let adapter = AntigravityAdapter::new();
        let listed = adapter
            .list_sessions(&ListFilter {
                env: Some(env.clone()),
                include_subagents: false,
                ..Default::default()
            })
            .await
            .unwrap();
        let listed_ids: HashSet<&str> = listed.iter().map(|s| s.conversation_id.as_str()).collect();
        assert!(
            !listed_ids.contains(race_subagent_id),
            "subagent race without USER_INPUT must be skipped: {listed_ids:?}"
        );
        assert!(
            !listed_ids.contains(empty_stub_id),
            "empty 0-step stub must be skipped: {listed_ids:?}"
        );
        assert!(listed_ids.contains(race_user_id));
        let preview_summary = listed
            .iter()
            .find(|s| s.conversation_id == preview_id)
            .expect("row with non-empty preview must be kept");
        assert_eq!(preview_summary.title, "Recover title from summary preview");

        let exported = adapter
            .export_session(
                preview_id,
                &ExportOptions {
                    env: Some(env.clone()),
                    include_native_mirror: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(exported.title, "Recover title from summary preview");

        // When `include_subagents: true`, the spawning subagent IS visible.
        let with_subagents = adapter
            .list_sessions(&ListFilter {
                env: Some(env),
                include_subagents: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(with_subagents
            .iter()
            .any(|s| s.conversation_id == race_subagent_id));
        assert!(!with_subagents
            .iter()
            .any(|s| s.conversation_id == empty_stub_id));

        // Streaming byte-buffer scanner skips invalid UTF-8 lines without aborting and still finds
        // subsequent USER_INPUT lines, while rejecting lines that only mention `user_input` inside text.
        let tricky_path = tmp.path().join("tricky.jsonl");
        let mut tricky_bytes = Vec::new();
        tricky_bytes.extend_from_slice(b"\xff\xfe invalid utf8 line\n");
        tricky_bytes.extend_from_slice(
            br#"{"type":"SYSTEM_MESSAGE","content":"mentions user_input in body only"}"#,
        );
        tricky_bytes.push(b'\n');
        fs::write(&tricky_path, &tricky_bytes).unwrap();
        assert!(!transcript_has_user_input(&tricky_path));

        tricky_bytes.extend_from_slice(
            br#"{"type":"USER_INPUT","source":"USER_EXPLICIT","content":"hello"}"#,
        );
        tricky_bytes.push(b'\n');
        fs::write(&tricky_path, &tricky_bytes).unwrap();
        assert!(transcript_has_user_input(&tricky_path));
    }
}
