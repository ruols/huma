//! Session ingestion, Device Affinity routing, Multi-Head fork/synthesize, restore binding,
//! and lazy/strict head hydration (`PHASE1_SPEC.md` §6).

use crate::cas::{
    fastcdc_chunk_ranges, pack_entry_for_snapshot, pack_entry_for_synthesize_note,
    pack_entry_for_turn,
};
use crate::db::{LocalChunkRecord, OutboxEventRecord, V2Database};
use crate::disagg::{disaggregate_turn_content, rehydrate_turn_content, TURN_BLOB_TOKEN_PREFIX};
use crate::error::{CoreError, CoreResult};
use crate::fingerprint::{
    resolve_project_identity_with_options, ProjectIdentity, ResolveProjectOptions,
};
use crate::hash::{
    hash_snapshot, hash_turn, sha256_bytes, SnapshotHashInput, TurnHashInput,
};
use crate::hlc::{current_wall_ms, HlcClock};
use crate::ids::{
    derive_fork_conversation_uuid, display_slugify, ContentHash, HarnessId, HeadId, OrgId,
    ProjectId, SessionId,
};
use crate::model::{
    ArtifactEntry, ArtifactKind, CodeProvenance, DlpActionTaken, DlpAuditEvent, DlpStatus,
    DlpTargetKind, ForkReason, HeadForkOrigin, HeadStatus, HumaEvent, HwalEvent, HwalEventPayload,
    LocalHeadBinding, Project, Session, SessionHead, SessionVisibility, SnapshotKind,
    SnapshotObject, TagOp, TokenUsage, ToolCall, TurnObject, TurnRole, TurnStatus, TurnType,
};
use crate::traits::{
    CasStore, DlpBinaryAction, DlpBinaryVerdict, DlpFinding, DlpPolicy, DlpScanner, PackEntry,
    PackEntryKind,
};
use crate::wal::hwal_event_to_outbox_record;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use uuid::Uuid;

/// SHA-256 of the empty byte slice `b""`.
const EMPTY_CONTENT_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Canonical artifact state signature used for Zero-Noop ingest comparison and identical-snapshot
/// coalescing (`(relative_path, artifact_kind, content_sha256, dlp_status)`).
pub(crate) type ArtifactSignature = (String, ArtifactKind, ContentHash, DlpStatus);

pub(crate) fn canonical_artifact_signatures(artifacts: &[ArtifactEntry]) -> Vec<ArtifactSignature> {
    let mut sigs: Vec<ArtifactSignature> = artifacts
        .iter()
        .map(|a| {
            (
                a.relative_path.clone(),
                a.artifact_kind,
                a.content_sha256.clone(),
                a.dlp_status,
            )
        })
        .collect();
    sigs.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.as_str().cmp(b.1.as_str()))
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.3.as_str().cmp(b.3.as_str()))
    });
    sigs
}

/// Aggregated native-mirror status derived consistently across `ingest.rs` and `wal.rs`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct NativeMirrorSummary {
    pub has_native_mirror: bool,
    pub native_mirror_hydrated: bool,
    pub native_mirror_redacted: bool,
}

/// Returns `true` when `entry` represents a genuinely empty 0-byte artifact (rather than an
/// unhydrated migrated/remote artifact pointer whose `chunk_hashes` list is empty).
pub(crate) fn is_truly_empty_artifact(entry: &ArtifactEntry) -> bool {
    entry.size_bytes == 0 && entry.content_sha256.as_str() == EMPTY_CONTENT_SHA256
}

/// Returns `true` when all chunks required by a non-stripped artifact are present in `cas`.
pub(crate) fn is_artifact_hydrated_in_cas(entry: &ArtifactEntry, cas: &dyn CasStore) -> bool {
    if entry.dlp_status == DlpStatus::StrippedByPolicy {
        return false;
    }
    if entry.chunk_hashes.is_empty() {
        return is_truly_empty_artifact(entry);
    }
    entry.chunk_hashes.iter().all(|c| cas.has_chunk(c.as_str()))
}

/// Summarizes native-mirror presence, local CAS hydration, and DLP redaction flags from a
/// snapshot's `ArtifactEntry` list so `ingest`, `fork`, `hydrate`, and `wal` replay never diverge.
pub(crate) fn summarize_native_mirror_state(
    artifacts: &[ArtifactEntry],
    cas: Option<&dyn CasStore>,
) -> NativeMirrorSummary {
    let mut has_native_mirror = false;
    let mut native_mirror_redacted = false;
    let mut all_mirrors_hydrated = true;

    for art in artifacts {
        if art.artifact_kind != ArtifactKind::NativeMirror {
            continue;
        }
        if art.dlp_status == DlpStatus::StrippedByPolicy {
            native_mirror_redacted = true;
        } else {
            has_native_mirror = true;
            let hydrated = cas
                .map(|store| is_artifact_hydrated_in_cas(art, store))
                .unwrap_or(false);
            if !hydrated {
                all_mirrors_hydrated = false;
            }
        }
    }

    NativeMirrorSummary {
        has_native_mirror,
        native_mirror_hydrated: has_native_mirror && all_mirrors_hydrated,
        native_mirror_redacted,
    }
}

// ---------------------------------------------------------------------------
// Ingestion Request & Outcome DTOs
// ---------------------------------------------------------------------------

/// Turn input supplied to [`ingest_exported_session`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestTurn {
    pub step_index: Option<u64>,
    pub role: TurnRole,
    pub turn_type: TurnType,
    pub content: String,
    pub thinking: Option<String>,
    pub tool_calls: Vec<ToolCall>,
    pub model: Option<String>,
    pub status: TurnStatus,
    pub usage: Option<TokenUsage>,
    pub code_provenance: Option<CodeProvenance>,
    pub created_at: String,
    pub metadata: Option<Value>,
}

/// Artifact input supplied to [`ingest_exported_session`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestArtifact {
    pub relative_path: String,
    pub artifact_kind: ArtifactKind,
    pub bytes: Vec<u8>,
    pub mime_type: Option<String>,
}

/// Exported session ingestion payload (`PHASE1_SPEC.md` §6).
#[derive(Debug, Clone)]
pub struct IngestRequest {
    pub org_id: OrgId,
    pub device_id: String,
    pub owner_actor_id: Option<String>,
    pub harness: HarnessId,
    /// Native conversation ID in the source harness (`None` -> fresh random UUIDv7 session).
    pub conversation_id: Option<String>,
    pub title: String,
    pub project_path: Option<String>,
    /// Optional pre-resolved project identity (skips filesystem probing when set).
    pub project_identity_override: Option<ProjectIdentity>,
    pub resolve_project_options: ResolveProjectOptions,
    pub visibility: SessionVisibility,
    pub tags: Vec<String>,
    pub created_at: String,
    pub updated_at: String,
    pub source_mtime_ms: Option<i64>,
    pub turns: Vec<IngestTurn>,
    pub artifacts: Vec<IngestArtifact>,
    pub context_markdown: Option<String>,
    pub snapshot_kind: SnapshotKind,
    pub checkpoint_name: Option<String>,
}

impl Default for IngestRequest {
    fn default() -> Self {
        let now = Utc::now().to_rfc3339();
        Self {
            org_id: OrgId::local(),
            device_id: "local-device".to_string(),
            owner_actor_id: None,
            harness: HarnessId::Manual,
            conversation_id: None,
            title: "Untitled Session".to_string(),
            project_path: None,
            project_identity_override: None,
            resolve_project_options: ResolveProjectOptions::default(),
            visibility: SessionVisibility::Private,
            tags: Vec::new(),
            created_at: now.clone(),
            updated_at: now,
            source_mtime_ms: None,
            turns: Vec::new(),
            artifacts: Vec::new(),
            context_markdown: None,
            snapshot_kind: SnapshotKind::HeadLatest,
            checkpoint_name: None,
        }
    }
}

/// Result returned by [`ingest_exported_session`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestOutcome {
    pub project_id: ProjectId,
    pub session_id: SessionId,
    pub head_id: HeadId,
    pub snapshot_hash: ContentHash,
    pub tip_turn_hash: Option<ContentHash>,
    pub pack_hash: ContentHash,
    pub turns_added: usize,
    pub turns_deduplicated: usize,
    pub artifacts_stored: usize,
    pub native_mirror_captured: bool,
    pub native_mirror_redacted: bool,
    pub created_new_session: bool,
    pub created_new_head: bool,
    pub forked_from_head_id: Option<HeadId>,
    pub dlp_findings_count: usize,
    /// Number of new `outbox_events` rows enqueued (`0` on a Zero-Noop short-circuit).
    pub outbox_events_added: usize,
    pub events: Vec<HumaEvent>,
}

// ---------------------------------------------------------------------------
// Explicit Fork, Synthesize, Restore Binding & Hydration DTOs
// ---------------------------------------------------------------------------

/// Request to create an explicit child head (e.g. cross-harness handoff or manual fork).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplicitForkRequest {
    pub session_id: SessionId,
    pub source_head_id: HeadId,
    pub target_device_id: String,
    pub target_owner_actor_id: Option<String>,
    pub target_harness: HarnessId,
    pub branch_name: Option<String>,
    pub fork_reason: ForkReason,
    pub target_conversation_id: Option<String>,
    /// When `true` and `target_conversation_id` is `Some`, writes a `local_head_bindings` entry.
    pub bind_locally: bool,
    pub created_at: Option<String>,
}

/// Result returned by [`create_explicit_fork`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkOutcome {
    pub session_id: SessionId,
    pub head: SessionHead,
    pub snapshot: SnapshotObject,
    pub pack_hash: ContentHash,
    pub binding: Option<LocalHeadBinding>,
    pub event: HumaEvent,
}

/// Request to combine `>= 2` sibling heads via a multi-parent [`TurnType::Synthesize`] turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SynthesizeRequest {
    pub session_id: SessionId,
    pub source_head_ids: Vec<HeadId>,
    pub device_id: String,
    pub owner_actor_id: Option<String>,
    pub harness: HarnessId,
    pub branch_name: Option<String>,
    pub content: String,
    pub note_summary: Option<String>,
    pub model: Option<String>,
    pub created_at: Option<String>,
    pub mark_sources_synthesized: bool,
}

/// Canonical JSON payload stored as a `PackEntryKind::SynthesizeNote` record in `.hpack`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SynthesizeNoteRecord {
    pub session_id: SessionId,
    pub target_head_id: HeadId,
    pub source_head_ids: Vec<HeadId>,
    pub synthesize_turn_hash: ContentHash,
    pub summary: String,
    pub created_at: String,
}

/// Result returned by [`synthesize_heads`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SynthesizeOutcome {
    pub session_id: SessionId,
    pub head: SessionHead,
    pub synthesize_turn: TurnObject,
    pub snapshot: SnapshotObject,
    pub pack_hash: ContentHash,
    pub events: Vec<HumaEvent>,
}

/// Outcome of [`resolve_restore_target_conversation_id`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreTargetResolution {
    pub target_conversation_id: String,
    pub reused_source_id: bool,
    pub binding: LocalHeadBinding,
}

/// Materialized artifact returned by [`hydrate_head_snapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HydratedArtifactData {
    pub relative_path: String,
    pub artifact_kind: ArtifactKind,
    pub content_sha256: ContentHash,
    pub size_bytes: u64,
    pub mime_type: Option<String>,
    pub dlp_status: DlpStatus,
    pub bytes: Vec<u8>,
    /// `false` when stripped by DLP policy or when lazy-hydration mode skipped missing chunks.
    pub hydrated: bool,
    pub missing_chunks: Vec<ContentHash>,
}

/// Options for [`hydrate_head_snapshot_with_options`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HydrateOptions {
    /// When `false` (default), any missing non-stripped CAS chunk returns `CoreError::MissingObject`.
    /// When `true`, missing chunks leave `HydratedArtifactData.hydrated = false` with `missing_chunks` populated.
    pub allow_unhydrated_chunks: bool,
}

/// Materialized head snapshot ready for adapter restore or export (`PHASE1_SPEC.md` §5.2 & §6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HydratedHeadData {
    pub session: Session,
    pub head: SessionHead,
    pub snapshot: Option<SnapshotObject>,
    pub turns: Vec<TurnObject>,
    pub artifacts: Vec<HydratedArtifactData>,
    pub context_markdown: Option<String>,
}

// ---------------------------------------------------------------------------
// 6-Step Ingest & Multi-Head Device Affinity State Machine (PHASE1_SPEC.md §6)
// ---------------------------------------------------------------------------

/// Executes the complete 6-step session ingestion and Device Affinity routing state machine
/// (`PHASE1_SPEC.md` §6).
pub fn ingest_exported_session(
    req: &IngestRequest,
    db: &V2Database,
    cas: &dyn CasStore,
    clock: &HlcClock,
    dlp: &dyn DlpScanner,
    dlp_policy: &DlpPolicy,
) -> CoreResult<IngestOutcome> {
    let now_iso = Utc::now().to_rfc3339();
    let mut emitted_events: Vec<HumaEvent> = Vec::new();
    let mut pending_audit_events: Vec<DlpAuditEvent> = Vec::new();
    let mut pending_outbox_events: Vec<OutboxEventRecord> = Vec::new();
    let mut chunk_records: Vec<LocalChunkRecord> = Vec::new();
    let mut all_required_chunks: BTreeSet<ContentHash> = BTreeSet::new();
    let mut dlp_findings_count = 0usize;

    // -----------------------------------------------------------------------
    // Step 1: TCC-safe project identity resolution
    // -----------------------------------------------------------------------
    let project_identity = match &req.project_identity_override {
        Some(override_id) => override_id.clone(),
        None => resolve_project_identity_with_options(
            req.project_path.as_deref(),
            &req.resolve_project_options,
        ),
    };
    let project_id = project_identity.project_id.clone();

    let existing_project = db.get_project(&project_id)?;
    let project_hlc = clock.tick();
    let project_name_changed = existing_project.as_ref().is_some_and(|prev| {
        !project_id.is_global()
            && !project_identity.name.trim().is_empty()
            && prev.name != project_identity.name
    });
    let project_needs_outbox = match &existing_project {
        None => true,
        Some(prev) => !prev.harnesses.contains(&req.harness) || project_name_changed,
    };
    let project_to_upsert = match &existing_project {
        Some(prev) => {
            let mut harnesses = prev.harnesses.clone();
            if !harnesses.contains(&req.harness) {
                harnesses.push(req.harness);
                harnesses.sort();
                harnesses.dedup();
            }
            Project {
                project_id: prev.project_id.clone(),
                org_id: prev.org_id.clone(),
                name: if project_name_changed {
                    project_identity.name.clone()
                } else {
                    prev.name.clone()
                },
                name_hlc: if project_name_changed {
                    project_hlc
                } else {
                    prev.name_hlc
                },
                kind: prev.kind,
                git_root_commit: prev
                    .git_root_commit
                    .clone()
                    .or(project_identity.git_root_commit.clone()),
                git_remote_url: prev
                    .git_remote_url
                    .clone()
                    .or(project_identity.git_remote_url.clone()),
                harnesses,
                created_at: prev.created_at.clone(),
                updated_hlc: project_hlc,
            }
        }
        None => Project {
            project_id: project_id.clone(),
            org_id: req.org_id.clone(),
            name: project_identity.name.clone(),
            name_hlc: project_hlc,
            kind: project_identity.kind,
            git_root_commit: project_identity.git_root_commit.clone(),
            git_remote_url: project_identity.git_remote_url.clone(),
            harnesses: vec![req.harness],
            created_at: req.created_at.clone(),
            updated_hlc: project_hlc,
        },
    };

    if project_needs_outbox {
        let ev = HwalEvent {
            event_id: Uuid::now_v7(),
            hlc: project_hlc,
            payload: HwalEventPayload::ProjectUpsert {
                project_id: project_to_upsert.project_id.clone(),
                org_id: project_to_upsert.org_id.clone(),
                name: project_to_upsert.name.clone(),
                project_kind: project_to_upsert.kind,
                git_root_commit: project_to_upsert.git_root_commit.clone(),
                git_remote_url: project_to_upsert.git_remote_url.clone(),
                harnesses: project_to_upsert.harnesses.clone(),
                created_at: project_to_upsert.created_at.clone(),
            },
        };
        pending_outbox_events.push(hwal_event_to_outbox_record(&ev, &now_iso)?);
    }

    // -----------------------------------------------------------------------
    // Step 2: Device Affinity routing (local_head_bindings -> session_heads -> new)
    // -----------------------------------------------------------------------
    let conv_id = req
        .conversation_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let route = resolve_device_affinity_route(
        db,
        req,
        &project_id,
        conv_id,
        dlp,
        dlp_policy,
    )?;

    let session_id = route.session_id;
    let head_id = route.head_id.clone();
    let created_new_session = route.created_new_session;
    let created_new_head = route.created_new_head;
    let forked_from = route.forked_from.clone();

    // Sanitize session title before storing or indexing in FTS5
    let title_dlp = dlp.sanitize_text(&req.title, dlp_policy);
    if title_dlp.blocked {
        let rule_id = first_rule_id(&title_dlp.findings);
        record_blocked_audit(
            db,
            session_id,
            &head_id,
            DlpTargetKind::Turn,
            "session:title",
            &title_dlp.findings,
            &now_iso,
        );
        return Err(CoreError::DlpBlocked {
            rule_id,
            message: "session title blocked by DLP policy".to_string(),
        });
    }
    if !title_dlp.findings.is_empty() {
        dlp_findings_count += title_dlp.findings.len();
        let total_matches: u32 = title_dlp.findings.iter().map(|f| f.match_count).sum();
        for finding in &title_dlp.findings {
            pending_audit_events.push(DlpAuditEvent {
                id: None,
                session_id,
                head_id: head_id.clone(),
                target_kind: DlpTargetKind::Turn,
                target_ref: "session:title".to_string(),
                rule_id: finding.rule_id.clone(),
                action_taken: DlpActionTaken::Redacted,
                match_count: finding.match_count,
                created_at: now_iso.clone(),
            });
        }
        emitted_events.push(HumaEvent::DlpTriggered {
            session_id,
            head_id: head_id.clone(),
            target_kind: DlpTargetKind::Turn,
            action: DlpActionTaken::Redacted,
            match_count: total_matches,
        });
    }
    let clean_title = if title_dlp.sanitized.trim().is_empty() {
        "Untitled Session".to_string()
    } else {
        title_dlp.sanitized
    };
    let clean_slug = display_slugify(&clean_title, "session", 48);

    let session_hlc = clock.tick();
    let (session_to_upsert, session_needs_outbox) = match route.existing_session {
        Some(prev) => {
            let title_changed = prev.title != clean_title;
            let project_upgraded = prev.project_id.is_global() && !project_id.is_global();
            let next_project_id = if project_upgraded {
                project_id.clone()
            } else {
                prev.project_id.clone()
            };
            let next = Session {
                project_id: next_project_id,
                title: if title_changed {
                    clean_title.clone()
                } else {
                    prev.title.clone()
                },
                display_slug: if title_changed {
                    clean_slug.clone()
                } else {
                    prev.display_slug.clone()
                },
                title_hlc: if title_changed {
                    session_hlc
                } else {
                    prev.title_hlc
                },
                updated_hlc: session_hlc,
                ..prev
            };
            (next, title_changed || project_upgraded)
        }
        None => {
            let fresh = Session {
                session_id,
                org_id: req.org_id.clone(),
                project_id: project_id.clone(),
                display_slug: clean_slug.clone(),
                title: clean_title.clone(),
                title_hlc: session_hlc,
                origin_harness: req.harness,
                origin_conversation_id: conv_id.map(ToString::to_string),
                origin_device_id: req.device_id.clone(),
                visibility: req.visibility,
                visibility_hlc: session_hlc,
                archived: false,
                archived_hlc: session_hlc,
                created_at: req.created_at.clone(),
                updated_hlc: session_hlc,
            };
            emitted_events.push(HumaEvent::SessionCreated {
                project_id: project_id.clone(),
                session_id,
                origin_harness: req.harness,
            });
            (fresh, true)
        }
    };

    if session_needs_outbox {
        let ev = HwalEvent {
            event_id: Uuid::now_v7(),
            hlc: session_hlc,
            payload: HwalEventPayload::SessionUpsert {
                project_id: session_to_upsert.project_id.clone(),
                session_id,
                display_slug: session_to_upsert.display_slug.clone(),
                title: session_to_upsert.title.clone(),
                origin_harness: session_to_upsert.origin_harness,
                origin_conversation_id: session_to_upsert.origin_conversation_id.clone(),
                origin_device_id: session_to_upsert.origin_device_id.clone(),
                visibility: session_to_upsert.visibility,
                archived: session_to_upsert.archived,
                created_at: session_to_upsert.created_at.clone(),
            },
        };
        pending_outbox_events.push(hwal_event_to_outbox_record(&ev, &now_iso)?);
    }

    if let Some(ref origin) = forked_from {
        emitted_events.push(HumaEvent::HeadForked {
            session_id,
            head_id: head_id.clone(),
            forked_from_head_id: origin.head_id.clone(),
            reason: origin.reason,
        });
    }

    // -----------------------------------------------------------------------
    // Step 3: Head-ancestor-scoped dedup + Pre-ingestion DLP + Turn hashing
    // -----------------------------------------------------------------------
    let mut existing_chain = if let Some(ref tip) = route.starting_tip_turn_hash {
        db.get_turn_ancestry_from_tip(tip)?
    } else {
        Vec::new()
    };

    let mut ancestor_turn_hashes: std::collections::HashSet<ContentHash> =
        existing_chain.iter().map(|t| t.turn_hash.clone()).collect();
    let mut ancestor_harness_steps: std::collections::HashSet<(HarnessId, u64)> = existing_chain
        .iter()
        .filter_map(|t| t.step_index.map(|s| (t.source_harness, s)))
        .collect();

    // First sanitize all incoming turns via DLP before hashing or matching prefixes.
    let mut sanitized_inputs: Vec<SanitizedTurnData> = Vec::with_capacity(req.turns.len());
    for (idx, input_turn) in req.turns.iter().enumerate() {
        let sanitized = sanitize_turn_fields(input_turn, dlp, dlp_policy);
        if sanitized.blocked {
            let rule_id = first_rule_id(&sanitized.findings);
            record_blocked_audit(
                db,
                session_id,
                &head_id,
                DlpTargetKind::Turn,
                &format!("turn_index:{idx}"),
                &sanitized.findings,
                &now_iso,
            );
            return Err(CoreError::DlpBlocked {
                rule_id,
                message: format!("turn {idx} blocked by DLP policy"),
            });
        }
        sanitized_inputs.push(sanitized);
    }

    // Detect if req.turns is a full re-export starting from the head's root (handles `step_index == None`
    // as well as v1-migrated heads whose legacy turns had `step_index == None` while v2 adapters now emit
    // `step_index == Some(n)`).
    let mut prefix_skip_count = 0usize;
    if !existing_chain.is_empty() && !sanitized_inputs.is_empty() {
        let mut expected_parent: Option<ContentHash> = None;
        for (i, st) in sanitized_inputs.iter().enumerate() {
            if i >= existing_chain.len() {
                break;
            }
            let input_turn = &req.turns[i];
            let candidate_hash = hash_turn(&TurnHashInput {
                session_id,
                parent_turn_ids: expected_parent.clone().into_iter().collect(),
                step_index: input_turn.step_index,
                role: input_turn.role,
                turn_type: input_turn.turn_type,
                source_harness: req.harness,
                content: st.content.clone(),
                thinking: st.thinking.clone(),
                tool_calls: st.tool_calls.clone(),
                created_at: input_turn.created_at.clone(),
            })?;
            let matched = if candidate_hash == existing_chain[i].turn_hash {
                true
            } else if existing_chain[i].step_index.is_none() && input_turn.step_index.is_some() {
                let legacy_hash = hash_turn(&TurnHashInput {
                    session_id,
                    parent_turn_ids: expected_parent.clone().into_iter().collect(),
                    step_index: None,
                    role: input_turn.role,
                    turn_type: input_turn.turn_type,
                    source_harness: req.harness,
                    content: st.content.clone(),
                    thinking: st.thinking.clone(),
                    tool_calls: st.tool_calls.clone(),
                    created_at: input_turn.created_at.clone(),
                })?;
                legacy_hash == existing_chain[i].turn_hash
            } else {
                false
            };
            if matched {
                prefix_skip_count += 1;
                if let Some(step_idx) = input_turn.step_index {
                    ancestor_harness_steps.insert((req.harness, step_idx));
                }
                expected_parent = Some(existing_chain[i].turn_hash.clone());
            } else {
                break;
            }
        }
    }

    // Multiset of remaining legacy `step_index == None` ancestor turns so shifted re-exports
    // after v1 migration do not append duplicate copies of already-migrated turns.
    let mut legacy_stepless_counts: std::collections::HashMap<
        (HarnessId, TurnRole, TurnType, String, String),
        usize,
    > = std::collections::HashMap::new();
    for existing in existing_chain.iter().skip(prefix_skip_count) {
        if existing.step_index.is_none() && !existing.created_at.trim().is_empty() {
            let key = (
                existing.source_harness,
                existing.role,
                existing.turn_type,
                existing.created_at.clone(),
                existing.content.clone(),
            );
            *legacy_stepless_counts.entry(key).or_insert(0) += 1;
        }
    }

    let mut current_tip = route.starting_tip_turn_hash.clone();
    let mut next_seq_hint = (existing_chain.len() as u64) + 1;
    let mut new_turns: Vec<TurnObject> = Vec::new();
    let mut turns_deduplicated = prefix_skip_count;

    for (idx, (input_turn, st)) in req
        .turns
        .iter()
        .zip(sanitized_inputs)
        .enumerate()
        .skip(prefix_skip_count)
    {
        let _ = idx;
        // Head-ancestor-scoped step_index dedup (keyed by (harness, step_index) — NEVER sibling heads!)
        if let Some(step_idx) = input_turn.step_index {
            if ancestor_harness_steps.contains(&(req.harness, step_idx)) {
                turns_deduplicated += 1;
                continue;
            }
            if !legacy_stepless_counts.is_empty() && !input_turn.created_at.trim().is_empty() {
                let legacy_key = (
                    req.harness,
                    input_turn.role,
                    input_turn.turn_type,
                    input_turn.created_at.clone(),
                    st.content.clone(),
                );
                if let Some(remaining) = legacy_stepless_counts.get_mut(&legacy_key) {
                    if *remaining > 0 {
                        *remaining -= 1;
                        ancestor_harness_steps.insert((req.harness, step_idx));
                        turns_deduplicated += 1;
                        continue;
                    }
                }
            }
        }

        let parent_turn_ids: Vec<ContentHash> = current_tip.clone().into_iter().collect();
        let hash_input = TurnHashInput {
            session_id,
            parent_turn_ids: parent_turn_ids.clone(),
            step_index: input_turn.step_index,
            role: input_turn.role,
            turn_type: input_turn.turn_type,
            source_harness: req.harness,
            content: st.content.clone(),
            thinking: st.thinking.clone(),
            tool_calls: st.tool_calls.clone(),
            created_at: input_turn.created_at.clone(),
        };
        let turn_hash = hash_turn(&hash_input)?;

        // Head-ancestor-scoped turn_hash dedup
        if ancestor_turn_hashes.contains(&turn_hash) {
            turns_deduplicated += 1;
            continue;
        }

        let turn_hlc = clock.tick();
        if !st.findings.is_empty() {
            dlp_findings_count += st.findings.len();
            let total_matches: u32 = st.findings.iter().map(|f| f.match_count).sum();
            for finding in &st.findings {
                pending_audit_events.push(DlpAuditEvent {
                    id: None,
                    session_id,
                    head_id: head_id.clone(),
                    target_kind: DlpTargetKind::Turn,
                    target_ref: turn_hash.to_string(),
                    rule_id: finding.rule_id.clone(),
                    action_taken: DlpActionTaken::Redacted,
                    match_count: finding.match_count,
                    created_at: now_iso.clone(),
                });
            }
            emitted_events.push(HumaEvent::DlpTriggered {
                session_id,
                head_id: head_id.clone(),
                target_kind: DlpTargetKind::Turn,
                action: DlpActionTaken::Redacted,
                match_count: total_matches,
            });
        }

        let turn_obj = TurnObject {
            turn_hash: turn_hash.clone(),
            session_id,
            parent_turn_ids,
            seq_hint: next_seq_hint,
            step_index: input_turn.step_index,
            role: input_turn.role,
            turn_type: input_turn.turn_type,
            source_harness: req.harness,
            source_device: req.device_id.clone(),
            model: input_turn.model.clone(),
            status: input_turn.status,
            code_provenance: input_turn.code_provenance.clone(),
            usage: input_turn.usage.clone(),
            content: st.content,
            thinking: st.thinking,
            tool_calls: st.tool_calls,
            pack_hash: None,
            dlp_redactions: st.redaction_count,
            created_at: input_turn.created_at.clone(),
            hlc: turn_hlc,
            metadata: st.metadata,
        };

        ancestor_turn_hashes.insert(turn_hash.clone());
        if let Some(step_idx) = input_turn.step_index {
            ancestor_harness_steps.insert((req.harness, step_idx));
        }
        current_tip = Some(turn_hash);
        next_seq_hint += 1;
        existing_chain.push(turn_obj.clone());
        new_turns.push(turn_obj);
    }

    // -----------------------------------------------------------------------
    // Step 4: Tiered Artifact & Native Mirror capture (ADR-5)
    // -----------------------------------------------------------------------
    let mut snapshot_artifacts: Vec<ArtifactEntry> = Vec::new();
    let mut seen_paths: BTreeSet<String> = BTreeSet::new();
    let mut context_blob_sha256: Option<ContentHash> = None;
    let mut artifacts_stored_this_ingest = 0usize;
    let mut native_mirror_captured_this_ingest = false;

    for art in &req.artifacts {
        let rel_path = sanitize_artifact_relative_path(&art.relative_path)?;
        // ADR-5: High-frequency Auto snapshots skip packaging new native binary mirrors
        // (prior NativeMirror entries are carried forward below with zero re-chunking).
        if art.artifact_kind == ArtifactKind::NativeMirror
            && !req.snapshot_kind.captures_native_mirror()
        {
            continue;
        }
        if !seen_paths.insert(rel_path.clone()) {
            continue;
        }

        match art.artifact_kind {
            ArtifactKind::User | ArtifactKind::Context => {
                let (payload_bytes, dlp_status, findings) =
                    if let Ok(text) = std::str::from_utf8(&art.bytes) {
                        let res = dlp.sanitize_text(text, dlp_policy);
                        if res.blocked {
                            let rule_id = first_rule_id(&res.findings);
                            record_blocked_audit(
                                db,
                                session_id,
                                &head_id,
                                DlpTargetKind::UserArtifact,
                                &rel_path,
                                &res.findings,
                                &now_iso,
                            );
                            return Err(CoreError::DlpBlocked {
                                rule_id,
                                message: format!("artifact '{rel_path}' blocked by DLP policy"),
                            });
                        }
                        (res.sanitized.into_bytes(), res.status, res.findings)
                    } else {
                        match dlp.inspect_binary(&art.bytes, dlp_policy) {
                            DlpBinaryVerdict::Clean => (art.bytes.clone(), DlpStatus::Clean, vec![]),
                            DlpBinaryVerdict::Matched {
                                findings,
                                recommended_action,
                            } => match recommended_action {
                                DlpBinaryAction::AllowWithWarning => {
                                    (art.bytes.clone(), DlpStatus::Warned, findings)
                                }
                                DlpBinaryAction::StripMirror => {
                                    dlp_findings_count += findings.len();
                                    let total_matches: u32 =
                                        findings.iter().map(|f| f.match_count).sum();
                                    for f in &findings {
                                        pending_audit_events.push(DlpAuditEvent {
                                            id: None,
                                            session_id,
                                            head_id: head_id.clone(),
                                            target_kind: DlpTargetKind::UserArtifact,
                                            target_ref: rel_path.clone(),
                                            rule_id: f.rule_id.clone(),
                                            action_taken: DlpActionTaken::Stripped,
                                            match_count: f.match_count,
                                            created_at: now_iso.clone(),
                                        });
                                    }
                                    emitted_events.push(HumaEvent::DlpTriggered {
                                        session_id,
                                        head_id: head_id.clone(),
                                        target_kind: DlpTargetKind::UserArtifact,
                                        action: DlpActionTaken::Stripped,
                                        match_count: total_matches,
                                    });
                                    snapshot_artifacts.push(ArtifactEntry {
                                        relative_path: rel_path,
                                        artifact_kind: art.artifact_kind,
                                        content_sha256: ContentHash::from_bytes(sha256_bytes(
                                            &art.bytes,
                                        )),
                                        size_bytes: 0,
                                        mime_type: art.mime_type.clone(),
                                        chunk_hashes: Vec::new(),
                                        dlp_status: DlpStatus::StrippedByPolicy,
                                    });
                                    artifacts_stored_this_ingest += 1;
                                    continue;
                                }
                                DlpBinaryAction::BlockSession => {
                                    let rule_id = first_rule_id(&findings);
                                    record_blocked_audit(
                                        db,
                                        session_id,
                                        &head_id,
                                        DlpTargetKind::UserArtifact,
                                        &rel_path,
                                        &findings,
                                        &now_iso,
                                    );
                                    return Err(CoreError::DlpBlocked {
                                        rule_id,
                                        message: format!(
                                            "binary artifact '{rel_path}' blocked by DLP policy"
                                        ),
                                    });
                                }
                            },
                        }
                    };

                if !findings.is_empty() {
                    dlp_findings_count += findings.len();
                    let action_taken = if dlp_status == DlpStatus::Warned {
                        DlpActionTaken::Warned
                    } else {
                        DlpActionTaken::Redacted
                    };
                    let total_matches: u32 = findings.iter().map(|f| f.match_count).sum();
                    for f in &findings {
                        pending_audit_events.push(DlpAuditEvent {
                            id: None,
                            session_id,
                            head_id: head_id.clone(),
                            target_kind: DlpTargetKind::UserArtifact,
                            target_ref: rel_path.clone(),
                            rule_id: f.rule_id.clone(),
                            action_taken,
                            match_count: f.match_count,
                            created_at: now_iso.clone(),
                        });
                    }
                    emitted_events.push(HumaEvent::DlpTriggered {
                        session_id,
                        head_id: head_id.clone(),
                        target_kind: DlpTargetKind::UserArtifact,
                        action: action_taken,
                        match_count: total_matches,
                    });
                }

                let receipt = store_blob_and_collect_chunks(
                    cas,
                    &payload_bytes,
                    &now_iso,
                    &mut chunk_records,
                    &mut all_required_chunks,
                )?;
                if art.artifact_kind == ArtifactKind::Context && rel_path == "context.md" {
                    context_blob_sha256 = Some(receipt.content_sha256.clone());
                }
                snapshot_artifacts.push(ArtifactEntry {
                    relative_path: rel_path,
                    artifact_kind: art.artifact_kind,
                    content_sha256: receipt.content_sha256,
                    size_bytes: receipt.total_raw_bytes,
                    mime_type: art.mime_type.clone(),
                    chunk_hashes: receipt.chunk_hashes,
                    dlp_status,
                });
                artifacts_stored_this_ingest += 1;
            }

            ArtifactKind::NativeMirror => {
                match dlp.inspect_binary(&art.bytes, dlp_policy) {
                    DlpBinaryVerdict::Clean => {
                        let receipt = store_blob_and_collect_chunks(
                            cas,
                            &art.bytes,
                            &now_iso,
                            &mut chunk_records,
                            &mut all_required_chunks,
                        )?;
                        native_mirror_captured_this_ingest = true;
                        snapshot_artifacts.push(ArtifactEntry {
                            relative_path: rel_path,
                            artifact_kind: ArtifactKind::NativeMirror,
                            content_sha256: receipt.content_sha256,
                            size_bytes: receipt.total_raw_bytes,
                            mime_type: art.mime_type.clone(),
                            chunk_hashes: receipt.chunk_hashes,
                            dlp_status: DlpStatus::Clean,
                        });
                        artifacts_stored_this_ingest += 1;
                    }
                    DlpBinaryVerdict::Matched {
                        findings,
                        recommended_action,
                    } => match recommended_action {
                        DlpBinaryAction::AllowWithWarning => {
                            let receipt = store_blob_and_collect_chunks(
                                cas,
                                &art.bytes,
                                &now_iso,
                                &mut chunk_records,
                                &mut all_required_chunks,
                            )?;
                            native_mirror_captured_this_ingest = true;
                            dlp_findings_count += findings.len();
                            let total_matches: u32 =
                                findings.iter().map(|f| f.match_count).sum();
                            for f in &findings {
                                pending_audit_events.push(DlpAuditEvent {
                                    id: None,
                                    session_id,
                                    head_id: head_id.clone(),
                                    target_kind: DlpTargetKind::NativeMirror,
                                    target_ref: rel_path.clone(),
                                    rule_id: f.rule_id.clone(),
                                    action_taken: DlpActionTaken::Warned,
                                    match_count: f.match_count,
                                    created_at: now_iso.clone(),
                                });
                            }
                            emitted_events.push(HumaEvent::DlpTriggered {
                                session_id,
                                head_id: head_id.clone(),
                                target_kind: DlpTargetKind::NativeMirror,
                                action: DlpActionTaken::Warned,
                                match_count: total_matches,
                            });
                            snapshot_artifacts.push(ArtifactEntry {
                                relative_path: rel_path,
                                artifact_kind: ArtifactKind::NativeMirror,
                                content_sha256: receipt.content_sha256,
                                size_bytes: receipt.total_raw_bytes,
                                mime_type: art.mime_type.clone(),
                                chunk_hashes: receipt.chunk_hashes,
                                dlp_status: DlpStatus::Warned,
                            });
                            artifacts_stored_this_ingest += 1;
                        }
                        DlpBinaryAction::StripMirror => {
                            // Enterprise default: drop raw bytes (0 bytes enter CAS), mark stripped.
                            dlp_findings_count += findings.len();
                            let total_matches: u32 =
                                findings.iter().map(|f| f.match_count).sum();
                            for f in &findings {
                                pending_audit_events.push(DlpAuditEvent {
                                    id: None,
                                    session_id,
                                    head_id: head_id.clone(),
                                    target_kind: DlpTargetKind::NativeMirror,
                                    target_ref: rel_path.clone(),
                                    rule_id: f.rule_id.clone(),
                                    action_taken: DlpActionTaken::Stripped,
                                    match_count: f.match_count,
                                    created_at: now_iso.clone(),
                                });
                            }
                            emitted_events.push(HumaEvent::DlpTriggered {
                                session_id,
                                head_id: head_id.clone(),
                                target_kind: DlpTargetKind::NativeMirror,
                                action: DlpActionTaken::Stripped,
                                match_count: total_matches,
                            });
                            snapshot_artifacts.push(ArtifactEntry {
                                relative_path: rel_path,
                                artifact_kind: ArtifactKind::NativeMirror,
                                content_sha256: ContentHash::from_bytes(sha256_bytes(&art.bytes)),
                                size_bytes: 0,
                                mime_type: art.mime_type.clone(),
                                chunk_hashes: Vec::new(),
                                dlp_status: DlpStatus::StrippedByPolicy,
                            });
                            artifacts_stored_this_ingest += 1;
                        }
                        DlpBinaryAction::BlockSession => {
                            let rule_id = first_rule_id(&findings);
                            record_blocked_audit(
                                db,
                                session_id,
                                &head_id,
                                DlpTargetKind::NativeMirror,
                                &rel_path,
                                &findings,
                                &now_iso,
                            );
                            return Err(CoreError::DlpBlocked {
                                rule_id,
                                message: format!(
                                    "native mirror '{rel_path}' blocked by DLP policy"
                                ),
                            });
                        }
                    },
                }
            }
        }
    }

    // ADR-5: On non-mirror-capturing snapshots (SnapshotKind::Auto), carry forward prior
    // NativeMirror ArtifactEntry metadata from the head's previous snapshot with ZERO
    // re-chunking or re-hashing of binary bytes since CAS chunks are immutable.
    if !req.snapshot_kind.captures_native_mirror() {
        if let Some(prior_snap_hash) = route
            .existing_head
            .as_ref()
            .and_then(|h| h.head_snapshot_hash.as_ref())
        {
            if let Some(prior_snap) = db.get_snapshot(prior_snap_hash)? {
                for prior_art in prior_snap.artifacts {
                    if prior_art.artifact_kind != ArtifactKind::NativeMirror {
                        continue;
                    }
                    if !seen_paths.insert(prior_art.relative_path.clone()) {
                        continue;
                    }
                    for chunk_hash in &prior_art.chunk_hashes {
                        all_required_chunks.insert(chunk_hash.clone());
                    }
                    snapshot_artifacts.push(prior_art);
                }
            }
        }
    }

    // Handle explicit `context_markdown` if provided and not already in `req.artifacts`
    if let Some(ref raw_ctx) = req.context_markdown {
        if !seen_paths.contains("context.md") {
            let res = dlp.sanitize_text(raw_ctx, dlp_policy);
            if res.blocked {
                let rule_id = first_rule_id(&res.findings);
                record_blocked_audit(
                    db,
                    session_id,
                    &head_id,
                    DlpTargetKind::UserArtifact,
                    "context.md",
                    &res.findings,
                    &now_iso,
                );
                return Err(CoreError::DlpBlocked {
                    rule_id,
                    message: "context.md blocked by DLP policy".to_string(),
                });
            }
            if !res.findings.is_empty() {
                dlp_findings_count += res.findings.len();
                let total_matches: u32 = res.findings.iter().map(|f| f.match_count).sum();
                for f in &res.findings {
                    pending_audit_events.push(DlpAuditEvent {
                        id: None,
                        session_id,
                        head_id: head_id.clone(),
                        target_kind: DlpTargetKind::UserArtifact,
                        target_ref: "context.md".to_string(),
                        rule_id: f.rule_id.clone(),
                        action_taken: DlpActionTaken::Redacted,
                        match_count: f.match_count,
                        created_at: now_iso.clone(),
                    });
                }
                emitted_events.push(HumaEvent::DlpTriggered {
                    session_id,
                    head_id: head_id.clone(),
                    target_kind: DlpTargetKind::UserArtifact,
                    action: DlpActionTaken::Redacted,
                    match_count: total_matches,
                });
            }
            let receipt = store_blob_and_collect_chunks(
                cas,
                res.sanitized.as_bytes(),
                &now_iso,
                &mut chunk_records,
                &mut all_required_chunks,
            )?;
            context_blob_sha256 = Some(receipt.content_sha256.clone());
            snapshot_artifacts.push(ArtifactEntry {
                relative_path: "context.md".to_string(),
                artifact_kind: ArtifactKind::Context,
                content_sha256: receipt.content_sha256,
                size_bytes: receipt.total_raw_bytes,
                mime_type: Some("text/markdown".to_string()),
                chunk_hashes: receipt.chunk_hashes,
                dlp_status: res.status,
            });
            artifacts_stored_this_ingest += 1;
        }
    }

    snapshot_artifacts.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    let mirror_summary = summarize_native_mirror_state(&snapshot_artifacts, Some(cas));

    let existing_active_tags: BTreeSet<String> = if !created_new_session {
        db.list_active_session_tags(session_id)?
            .into_iter()
            .collect()
    } else {
        BTreeSet::new()
    };
    let tags_unchanged = req
        .tags
        .iter()
        .map(|t| t.trim())
        .filter(|t| !t.is_empty())
        .all(|t| existing_active_tags.contains(t));

    // -----------------------------------------------------------------------
    // Zero-Noop Short-Circuit (Huma v2.1.0 Plan C):
    // If an existing head has zero new turns, unchanged session/head/tag metadata,
    // no checkpoint/fork/synthesize semantics, no DLP audit events, and identical
    // context + canonical artifact signatures compared to its prior snapshot, return
    // immediately with ZERO new .hpack, ZERO new snapshots row, and ZERO outbox events!
    // -----------------------------------------------------------------------
    if let Some(ref existing_head) = route.existing_head {
        let can_short_circuit_meta = new_turns.is_empty()
            && matches!(req.snapshot_kind, SnapshotKind::Auto | SnapshotKind::HeadLatest)
            && pending_audit_events.is_empty()
            && req.checkpoint_name.is_none()
            && !project_needs_outbox
            && !session_needs_outbox
            && existing_head.harness == req.harness
            && existing_head.source_conversation_id.as_deref() == conv_id
            && tags_unchanged;

        if can_short_circuit_meta {
            if let Some(ref prior_snap_hash) = existing_head.head_snapshot_hash {
                if let Some(prior_snap) = db.get_snapshot(prior_snap_hash)? {
                    if let Some(prior_pack_hash) = prior_snap.pack_hash.clone() {
                        let same_state = prior_snap.tip_turn_hash == current_tip
                            && prior_snap.context_blob_sha256 == context_blob_sha256
                            && canonical_artifact_signatures(&prior_snap.artifacts)
                                == canonical_artifact_signatures(&snapshot_artifacts);

                        if same_state {
                            // Refresh only the local-only mtime watermark when needed so subsequent
                            // daemon scans can skip unchanged conversations without touching CAS/outbox.
                            if let Some(cid) = conv_id {
                                let existing_binding = db.find_binding(req.harness, cid)?;
                                let needs_binding_refresh = existing_binding.is_none_or(|b| {
                                    req.source_mtime_ms.is_some()
                                        && b.last_ingested_mtime_ms != req.source_mtime_ms
                                });
                                if needs_binding_refresh {
                                    db.upsert_binding(&LocalHeadBinding {
                                        harness: req.harness,
                                        source_conversation_id: cid.to_string(),
                                        session_id,
                                        head_id: head_id.clone(),
                                        bound_project_id: project_id.clone(),
                                        last_ingested_mtime_ms: req.source_mtime_ms,
                                        last_ingested_turn_cnt: existing_chain.len() as u64,
                                        bound_at: now_iso.clone(),
                                    })?;
                                }
                            }

                            return Ok(IngestOutcome {
                                project_id,
                                session_id,
                                head_id,
                                snapshot_hash: prior_snap.snapshot_hash,
                                tip_turn_hash: current_tip,
                                pack_hash: prior_pack_hash,
                                turns_added: 0,
                                turns_deduplicated,
                                artifacts_stored: 0,
                                native_mirror_captured: false,
                                native_mirror_redacted: mirror_summary.native_mirror_redacted,
                                created_new_session: false,
                                created_new_head: false,
                                forked_from_head_id: None,
                                dlp_findings_count: 0,
                                outbox_events_added: 0,
                                events: Vec::new(),
                            });
                        }
                    }
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Step 5: Package HPACK1 (with Semantic Turn Disaggregation) & Commit
    //         atomically in ONE SQLite IMMEDIATE tx
    // -----------------------------------------------------------------------
    let parent_snapshot_hash = route
        .existing_head
        .as_ref()
        .and_then(|h| h.head_snapshot_hash.clone())
        .or_else(|| forked_from.as_ref().and_then(|f| f.snapshot_hash.clone()));

    let snap_hlc = clock.tick();
    let snapshot_hash = hash_snapshot(&SnapshotHashInput {
        session_id,
        head_id: head_id.clone(),
        parent_snapshot_hash: parent_snapshot_hash.clone(),
        tip_turn_hash: current_tip.clone(),
        snapshot_kind: req.snapshot_kind,
        checkpoint_name: req.checkpoint_name.clone(),
        context_blob_sha256: context_blob_sha256.clone(),
        artifacts: snapshot_artifacts.clone(),
        created_at: req.updated_at.clone(),
    })?;

    let mut snapshot_obj = SnapshotObject {
        snapshot_hash: snapshot_hash.clone(),
        session_id,
        head_id: head_id.clone(),
        parent_snapshot_hash,
        tip_turn_hash: current_tip.clone(),
        snapshot_kind: req.snapshot_kind,
        checkpoint_name: req.checkpoint_name.clone(),
        context_blob_sha256,
        artifacts: snapshot_artifacts,
        pack_hash: None,
        created_at: req.updated_at.clone(),
        hlc: snap_hlc,
    };

    // Pack new turns (disaggregating >= 4 KiB blocks ONLY in the wire copy!) + snapshot into HPACK1.
    // Local SQLite `turns.content_text` and `fts_turns` retain the full original sanitized text.
    let mut pack_entries: Vec<PackEntry> = Vec::with_capacity(new_turns.len() + 1);
    let mut turn_blob_chunks: BTreeSet<ContentHash> = BTreeSet::new();
    for turn in &new_turns {
        let disagg = disaggregate_turn_content(&turn.content, cas, &now_iso)?;
        if disagg.blobs_extracted > 0 {
            for ch in disagg.turn_blob_chunks {
                turn_blob_chunks.insert(ch.clone());
                all_required_chunks.insert(ch);
            }
            chunk_records.extend(disagg.chunk_records);
            let mut wire_turn = turn.clone();
            wire_turn.content = disagg.wire_text;
            pack_entries.push(pack_entry_for_turn(&wire_turn)?);
        } else {
            pack_entries.push(pack_entry_for_turn(turn)?);
        }
    }
    pack_entries.push(pack_entry_for_snapshot(&snapshot_obj)?);

    let pack_receipt = cas.write_pack(&pack_entries)?;
    let pack_hash = pack_receipt.pack_hash;
    for turn in &mut new_turns {
        turn.pack_hash = Some(pack_hash.clone());
    }
    snapshot_obj.pack_hash = Some(pack_hash.clone());

    let head_hlc = clock.tick();
    let total_turn_count = existing_chain.len() as u64;
    let last_turn_at = existing_chain
        .last()
        .map(|t| t.created_at.clone())
        .or_else(|| route.existing_head.as_ref().and_then(|h| h.last_turn_at.clone()));

    let updated_head = SessionHead {
        session_id,
        head_id: head_id.clone(),
        owner_device_id: req.device_id.clone(),
        owner_actor_id: req
            .owner_actor_id
            .clone()
            .or_else(|| route.existing_head.as_ref().and_then(|h| h.owner_actor_id.clone())),
        harness: req.harness,
        source_conversation_id: conv_id
            .map(ToString::to_string)
            .or_else(|| route.existing_head.as_ref().and_then(|h| h.source_conversation_id.clone())),
        head_snapshot_hash: Some(snapshot_hash.clone()),
        tip_turn_hash: current_tip.clone(),
        forked_from: forked_from.clone().or_else(|| {
            route
                .existing_head
                .as_ref()
                .and_then(|h| h.forked_from.clone())
        }),
        status: route
            .existing_head
            .as_ref()
            .map(|h| h.status)
            .unwrap_or(HeadStatus::Active),
        turn_count: total_turn_count,
        artifact_count: snapshot_obj.artifacts.len() as u64,
        has_native_mirror: mirror_summary.has_native_mirror,
        native_mirror_hydrated: mirror_summary.native_mirror_hydrated,
        native_mirror_redacted: mirror_summary.native_mirror_redacted,
        last_turn_at,
        updated_hlc: head_hlc,
    };

    let head_advance_event = HwalEvent {
        event_id: Uuid::now_v7(),
        hlc: head_hlc,
        payload: HwalEventPayload::HeadAdvance {
            project_id: project_id.clone(),
            session_id,
            head_id: head_id.clone(),
            harness: req.harness,
            source_conversation_id: updated_head.source_conversation_id.clone(),
            snapshot_hash: snapshot_hash.clone(),
            tip_turn_hash: current_tip.clone(),
            pack_hash: pack_hash.clone(),
            required_chunks: all_required_chunks.into_iter().collect(),
            turn_blob_chunks: turn_blob_chunks.into_iter().collect(),
            forked_from: updated_head.forked_from.clone(),
        },
    };
    pending_outbox_events.push(hwal_event_to_outbox_record(&head_advance_event, &now_iso)?);

    // Prepare tag deltas (skip tags already active on the session or duplicated in `req.tags`)
    let mut tag_events = Vec::new();
    let mut seen_new_tags: BTreeSet<String> = existing_active_tags;
    for tag in &req.tags {
        let trimmed = tag.trim();
        if trimmed.is_empty() || !seen_new_tags.insert(trimmed.to_string()) {
            continue;
        }
        let tag_hlc = clock.tick();
        let ev = HwalEvent {
            event_id: Uuid::now_v7(),
            hlc: tag_hlc,
            payload: HwalEventPayload::TagDelta {
                session_id,
                tag: trimmed.to_string(),
                op: TagOp::Add,
            },
        };
        pending_outbox_events.push(hwal_event_to_outbox_record(&ev, &now_iso)?);
        tag_events.push((trimmed.to_string(), tag_hlc));
    }

    let outbox_events_added = pending_outbox_events.len();

    // Single atomic SQLite IMMEDIATE transaction
    db.with_immediate_tx(|tx| {
        tx.upsert_project(&project_to_upsert)?;
        tx.upsert_session(&session_to_upsert)?;
        tx.upsert_head(&updated_head)?;

        if let Some(cid) = conv_id {
            tx.upsert_binding(&LocalHeadBinding {
                harness: req.harness,
                source_conversation_id: cid.to_string(),
                session_id,
                head_id: head_id.clone(),
                bound_project_id: project_id.clone(),
                last_ingested_mtime_ms: req.source_mtime_ms,
                last_ingested_turn_cnt: total_turn_count,
                bound_at: now_iso.clone(),
            })?;
        }

        for turn in &new_turns {
            tx.insert_turn(turn)?;
        }

        for chunk in &chunk_records {
            tx.upsert_local_chunk(chunk)?;
        }

        tx.insert_snapshot(&snapshot_obj)?;

        for (tag, tag_hlc) in &tag_events {
            tx.add_session_tag(session_id, tag, *tag_hlc)?;
        }

        for audit in &pending_audit_events {
            tx.insert_dlp_audit_event(audit)?;
        }

        for outbox in &pending_outbox_events {
            tx.enqueue_outbox_event(outbox)?;
        }

        Ok(())
    })?;

    let turns_added = new_turns.len();
    emitted_events.push(HumaEvent::HeadUpdated {
        session_id,
        head_id: head_id.clone(),
        turns_added,
    });

    Ok(IngestOutcome {
        project_id,
        session_id,
        head_id,
        snapshot_hash,
        tip_turn_hash: current_tip,
        pack_hash,
        turns_added,
        turns_deduplicated,
        artifacts_stored: artifacts_stored_this_ingest,
        native_mirror_captured: native_mirror_captured_this_ingest,
        native_mirror_redacted: mirror_summary.native_mirror_redacted,
        created_new_session,
        created_new_head,
        forked_from_head_id: forked_from.map(|f| f.head_id),
        dlp_findings_count,
        outbox_events_added,
        events: emitted_events,
    })
}

// ---------------------------------------------------------------------------
// Explicit Fork (Cross-Harness Handoff / Manual Fork)
// ---------------------------------------------------------------------------

/// Creates an explicit child [`SessionHead`] under the same `session_id` branching off
/// `source_head_id`'s current tip turn (e.g. Antigravity -> Claude Code cross-harness handoff).
pub fn create_explicit_fork(
    req: &ExplicitForkRequest,
    db: &V2Database,
    cas: &dyn CasStore,
    clock: &HlcClock,
) -> CoreResult<ForkOutcome> {
    let now_iso = req
        .created_at
        .clone()
        .unwrap_or_else(|| Utc::now().to_rfc3339());

    let session = db
        .get_session(req.session_id)?
        .ok_or_else(|| CoreError::NotFound {
            entity: "Session",
            id: req.session_id.to_string(),
        })?;
    let source_head = db
        .get_head(req.session_id, &req.source_head_id)?
        .ok_or_else(|| CoreError::NotFound {
            entity: "SessionHead",
            id: format!("{}/{}", req.session_id, req.source_head_id),
        })?;
    let project = db
        .get_project(&session.project_id)?
        .ok_or_else(|| CoreError::NotFound {
            entity: "Project",
            id: session.project_id.to_string(),
        })?;

    let branch_label = req
        .branch_name
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(short_fork_nonce);
    let new_head_id = HeadId::new(&req.target_device_id, req.target_harness, &branch_label);

    if db.get_head(req.session_id, &new_head_id)?.is_some() {
        return Err(CoreError::Conflict(format!(
            "head '{new_head_id}' already exists in session '{}'",
            req.session_id
        )));
    }

    // Carry over non-mirror context/user artifacts from the source snapshot so the forked head
    // has immediate context without copying incompatible native binary stores across harnesses.
    let source_snapshot = match &source_head.head_snapshot_hash {
        Some(h) => db.get_snapshot(h)?,
        None => None,
    };
    let inherited_artifacts: Vec<ArtifactEntry> = source_snapshot
        .as_ref()
        .map(|s| {
            s.artifacts
                .iter()
                .filter(|a| {
                    a.artifact_kind != ArtifactKind::NativeMirror
                        || req.target_harness == source_head.harness
                })
                .cloned()
                .collect()
        })
        .unwrap_or_default();

    let required_chunks: Vec<ContentHash> = inherited_artifacts
        .iter()
        .flat_map(|a| a.chunk_hashes.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let snap_hlc = clock.tick();
    let snapshot_hash = hash_snapshot(&SnapshotHashInput {
        session_id: req.session_id,
        head_id: new_head_id.clone(),
        parent_snapshot_hash: source_head.head_snapshot_hash.clone(),
        tip_turn_hash: source_head.tip_turn_hash.clone(),
        snapshot_kind: SnapshotKind::Fork,
        checkpoint_name: None,
        context_blob_sha256: source_snapshot
            .as_ref()
            .and_then(|s| s.context_blob_sha256.clone()),
        artifacts: inherited_artifacts.clone(),
        created_at: now_iso.clone(),
    })?;

    let mut snapshot = SnapshotObject {
        snapshot_hash: snapshot_hash.clone(),
        session_id: req.session_id,
        head_id: new_head_id.clone(),
        parent_snapshot_hash: source_head.head_snapshot_hash.clone(),
        tip_turn_hash: source_head.tip_turn_hash.clone(),
        snapshot_kind: SnapshotKind::Fork,
        checkpoint_name: None,
        context_blob_sha256: source_snapshot
            .as_ref()
            .and_then(|s| s.context_blob_sha256.clone()),
        artifacts: inherited_artifacts,
        pack_hash: None,
        created_at: now_iso.clone(),
        hlc: snap_hlc,
    };

    let pack_receipt = cas.write_pack(&[pack_entry_for_snapshot(&snapshot)?])?;
    snapshot.pack_hash = Some(pack_receipt.pack_hash.clone());

    let head_hlc = clock.tick();
    let fork_origin = HeadForkOrigin {
        head_id: source_head.head_id.clone(),
        turn_hash: source_head.tip_turn_hash.clone(),
        snapshot_hash: source_head.head_snapshot_hash.clone(),
        reason: req.fork_reason,
    };

    let fork_mirror_summary = summarize_native_mirror_state(&snapshot.artifacts, Some(cas));
    let new_head = SessionHead {
        session_id: req.session_id,
        head_id: new_head_id.clone(),
        owner_device_id: req.target_device_id.clone(),
        owner_actor_id: req.target_owner_actor_id.clone(),
        harness: req.target_harness,
        source_conversation_id: req.target_conversation_id.clone(),
        head_snapshot_hash: Some(snapshot_hash.clone()),
        tip_turn_hash: source_head.tip_turn_hash.clone(),
        forked_from: Some(fork_origin.clone()),
        status: HeadStatus::Active,
        turn_count: source_head.turn_count,
        artifact_count: snapshot.artifacts.len() as u64,
        has_native_mirror: fork_mirror_summary.has_native_mirror,
        native_mirror_hydrated: fork_mirror_summary.native_mirror_hydrated,
        native_mirror_redacted: fork_mirror_summary.native_mirror_redacted,
        last_turn_at: source_head.last_turn_at.clone(),
        updated_hlc: head_hlc,
    };

    let mut updated_project = project.clone();
    let project_changed = !updated_project.harnesses.contains(&req.target_harness);
    if project_changed {
        updated_project.harnesses.push(req.target_harness);
        updated_project.harnesses.sort();
        updated_project.harnesses.dedup();
        updated_project.updated_hlc = clock.tick();
    }

    let binding = if req.bind_locally {
        req.target_conversation_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|cid| LocalHeadBinding {
                harness: req.target_harness,
                source_conversation_id: cid.to_string(),
                session_id: req.session_id,
                head_id: new_head_id.clone(),
                bound_project_id: session.project_id.clone(),
                last_ingested_mtime_ms: None,
                last_ingested_turn_cnt: source_head.turn_count,
                bound_at: now_iso.clone(),
            })
    } else {
        None
    };

    let head_advance = HwalEvent {
        event_id: Uuid::now_v7(),
        hlc: head_hlc,
        payload: HwalEventPayload::HeadAdvance {
            project_id: session.project_id.clone(),
            session_id: req.session_id,
            head_id: new_head_id.clone(),
            harness: req.target_harness,
            source_conversation_id: req.target_conversation_id.clone(),
            snapshot_hash,
            tip_turn_hash: source_head.tip_turn_hash.clone(),
            pack_hash: pack_receipt.pack_hash.clone(),
            required_chunks,
            turn_blob_chunks: Vec::new(),
            forked_from: Some(fork_origin),
        },
    };
    let head_outbox = hwal_event_to_outbox_record(&head_advance, &now_iso)?;

    let proj_outbox = if project_changed {
        let ev = HwalEvent {
            event_id: Uuid::now_v7(),
            hlc: updated_project.updated_hlc,
            payload: HwalEventPayload::ProjectUpsert {
                project_id: updated_project.project_id.clone(),
                org_id: updated_project.org_id.clone(),
                name: updated_project.name.clone(),
                project_kind: updated_project.kind,
                git_root_commit: updated_project.git_root_commit.clone(),
                git_remote_url: updated_project.git_remote_url.clone(),
                harnesses: updated_project.harnesses.clone(),
                created_at: updated_project.created_at.clone(),
            },
        };
        Some(hwal_event_to_outbox_record(&ev, &now_iso)?)
    } else {
        None
    };

    db.with_immediate_tx(|tx| {
        if project_changed {
            tx.upsert_project(&updated_project)?;
        }
        tx.upsert_head(&new_head)?;
        tx.insert_snapshot(&snapshot)?;
        if let Some(ref b) = binding {
            tx.upsert_binding(b)?;
        }
        if let Some(ref p_ev) = proj_outbox {
            tx.enqueue_outbox_event(p_ev)?;
        }
        tx.enqueue_outbox_event(&head_outbox)?;
        Ok(())
    })?;

    Ok(ForkOutcome {
        session_id: req.session_id,
        head: new_head,
        snapshot,
        pack_hash: pack_receipt.pack_hash,
        binding,
        event: HumaEvent::HeadForked {
            session_id: req.session_id,
            head_id: new_head_id,
            forked_from_head_id: req.source_head_id.clone(),
            reason: req.fork_reason,
        },
    })
}

// ---------------------------------------------------------------------------
// Multi-Parent Head Synthesis (TurnType::Synthesize)
// ---------------------------------------------------------------------------

/// Combines `>= 2` heads of the same logical session into a new synthesized head with a
/// multi-parent [`TurnType::Synthesize`] DAG turn referencing every source head's tip turn.
pub fn synthesize_heads(
    req: &SynthesizeRequest,
    db: &V2Database,
    cas: &dyn CasStore,
    clock: &HlcClock,
    dlp: &dyn DlpScanner,
    dlp_policy: &DlpPolicy,
) -> CoreResult<SynthesizeOutcome> {
    let now_iso = req
        .created_at
        .clone()
        .unwrap_or_else(|| Utc::now().to_rfc3339());

    // Deduplicate source head IDs preserving order and enforce >= 2 heads.
    let mut unique_sources: Vec<HeadId> = Vec::new();
    for hid in &req.source_head_ids {
        if !unique_sources.contains(hid) {
            unique_sources.push(hid.clone());
        }
    }
    if unique_sources.len() < 2 {
        return Err(CoreError::Conflict(
            "synthesize_heads requires at least 2 distinct source heads".to_string(),
        ));
    }

    let session = db
        .get_session(req.session_id)?
        .ok_or_else(|| CoreError::NotFound {
            entity: "Session",
            id: req.session_id.to_string(),
        })?;

    let mut source_heads = Vec::with_capacity(unique_sources.len());
    let mut parent_turn_ids = Vec::new();
    for hid in &unique_sources {
        let h = db
            .get_head(req.session_id, hid)?
            .ok_or_else(|| CoreError::NotFound {
                entity: "SessionHead",
                id: format!("{}/{}", req.session_id, hid),
            })?;
        if let Some(ref tip) = h.tip_turn_hash {
            if !parent_turn_ids.contains(tip) {
                parent_turn_ids.push(tip.clone());
            }
        }
        source_heads.push(h);
    }

    let branch_label = req
        .branch_name
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("synth-{}", &Uuid::now_v7().simple().to_string()[..8]));
    let target_head_id = HeadId::new(&req.device_id, req.harness, &branch_label);

    let dlp_res = dlp.sanitize_text(&req.content, dlp_policy);
    if dlp_res.blocked {
        let rule_id = first_rule_id(&dlp_res.findings);
        record_blocked_audit(
            db,
            req.session_id,
            &target_head_id,
            DlpTargetKind::Turn,
            "synthesize",
            &dlp_res.findings,
            &now_iso,
        );
        return Err(CoreError::DlpBlocked {
            rule_id,
            message: "synthesize turn content blocked by DLP policy".to_string(),
        });
    }

    let mut events = Vec::new();
    let mut audit_events = Vec::new();

    let max_source_turns = source_heads.iter().map(|h| h.turn_count).max().unwrap_or(0);
    let turn_hash = hash_turn(&TurnHashInput {
        session_id: req.session_id,
        parent_turn_ids: parent_turn_ids.clone(),
        step_index: None,
        role: TurnRole::Assistant,
        turn_type: TurnType::Synthesize,
        source_harness: req.harness,
        content: dlp_res.sanitized.clone(),
        thinking: None,
        tool_calls: Vec::new(),
        created_at: now_iso.clone(),
    })?;

    if !dlp_res.findings.is_empty() {
        let total_matches: u32 = dlp_res.findings.iter().map(|f| f.match_count).sum();
        for f in &dlp_res.findings {
            audit_events.push(DlpAuditEvent {
                id: None,
                session_id: req.session_id,
                head_id: target_head_id.clone(),
                target_kind: DlpTargetKind::Turn,
                target_ref: turn_hash.to_string(),
                rule_id: f.rule_id.clone(),
                action_taken: DlpActionTaken::Redacted,
                match_count: f.match_count,
                created_at: now_iso.clone(),
            });
        }
        events.push(HumaEvent::DlpTriggered {
            session_id: req.session_id,
            head_id: target_head_id.clone(),
            target_kind: DlpTargetKind::Turn,
            action: DlpActionTaken::Redacted,
            match_count: total_matches,
        });
    }

    let turn_hlc = clock.tick();
    let mut synthesize_turn = TurnObject {
        turn_hash: turn_hash.clone(),
        session_id: req.session_id,
        parent_turn_ids,
        seq_hint: max_source_turns + 1,
        step_index: None,
        role: TurnRole::Assistant,
        turn_type: TurnType::Synthesize,
        source_harness: req.harness,
        source_device: req.device_id.clone(),
        model: req.model.clone(),
        status: TurnStatus::Completed,
        code_provenance: None,
        usage: None,
        content: dlp_res.sanitized,
        thinking: None,
        tool_calls: Vec::new(),
        pack_hash: None,
        dlp_redactions: dlp_res.redaction_count,
        created_at: now_iso.clone(),
        hlc: turn_hlc,
        metadata: Some(serde_json::json!({
            "synthesizedFromHeads": unique_sources,
        })),
    };

    let primary_source = &source_heads[0];
    let snap_hlc = clock.tick();
    let snapshot_hash = hash_snapshot(&SnapshotHashInput {
        session_id: req.session_id,
        head_id: target_head_id.clone(),
        parent_snapshot_hash: primary_source.head_snapshot_hash.clone(),
        tip_turn_hash: Some(turn_hash.clone()),
        snapshot_kind: SnapshotKind::Synthesize,
        checkpoint_name: None,
        context_blob_sha256: None,
        artifacts: Vec::new(),
        created_at: now_iso.clone(),
    })?;

    let mut snapshot = SnapshotObject {
        snapshot_hash: snapshot_hash.clone(),
        session_id: req.session_id,
        head_id: target_head_id.clone(),
        parent_snapshot_hash: primary_source.head_snapshot_hash.clone(),
        tip_turn_hash: Some(turn_hash.clone()),
        snapshot_kind: SnapshotKind::Synthesize,
        checkpoint_name: None,
        context_blob_sha256: None,
        artifacts: Vec::new(),
        pack_hash: None,
        created_at: now_iso.clone(),
        hlc: snap_hlc,
    };

    let note = SynthesizeNoteRecord {
        session_id: req.session_id,
        target_head_id: target_head_id.clone(),
        source_head_ids: unique_sources.clone(),
        synthesize_turn_hash: turn_hash.clone(),
        summary: req
            .note_summary
            .clone()
            .unwrap_or_else(|| format!("Synthesized {} heads", unique_sources.len())),
        created_at: now_iso.clone(),
    };

    let synth_disagg = disaggregate_turn_content(&synthesize_turn.content, cas, &now_iso)?;
    let synth_turn_blob_chunks = synth_disagg.turn_blob_chunks;
    let synth_chunk_records = synth_disagg.chunk_records;
    let wire_synth_turn = if synth_disagg.blobs_extracted > 0 {
        let mut wt = synthesize_turn.clone();
        wt.content = synth_disagg.wire_text;
        wt
    } else {
        synthesize_turn.clone()
    };

    let pack_receipt = cas.write_pack(&[
        pack_entry_for_turn(&wire_synth_turn)?,
        pack_entry_for_snapshot(&snapshot)?,
        pack_entry_for_synthesize_note(&note)?,
    ])?;
    synthesize_turn.pack_hash = Some(pack_receipt.pack_hash.clone());
    snapshot.pack_hash = Some(pack_receipt.pack_hash.clone());

    let head_hlc = clock.tick();
    let fork_origin = HeadForkOrigin {
        head_id: primary_source.head_id.clone(),
        turn_hash: primary_source.tip_turn_hash.clone(),
        snapshot_hash: primary_source.head_snapshot_hash.clone(),
        reason: ForkReason::Synthesize,
    };

    let mut new_head = SessionHead {
        session_id: req.session_id,
        head_id: target_head_id.clone(),
        owner_device_id: req.device_id.clone(),
        owner_actor_id: req.owner_actor_id.clone(),
        harness: req.harness,
        source_conversation_id: None,
        head_snapshot_hash: Some(snapshot_hash.clone()),
        tip_turn_hash: Some(turn_hash.clone()),
        forked_from: Some(fork_origin.clone()),
        status: HeadStatus::Active,
        turn_count: 1,
        artifact_count: 0,
        has_native_mirror: false,
        native_mirror_hydrated: false,
        native_mirror_redacted: false,
        last_turn_at: Some(now_iso.clone()),
        updated_hlc: head_hlc,
    };

    let head_advance = HwalEvent {
        event_id: Uuid::now_v7(),
        hlc: head_hlc,
        payload: HwalEventPayload::HeadAdvance {
            project_id: session.project_id.clone(),
            session_id: req.session_id,
            head_id: target_head_id.clone(),
            harness: req.harness,
            source_conversation_id: None,
            snapshot_hash,
            tip_turn_hash: Some(turn_hash),
            pack_hash: pack_receipt.pack_hash.clone(),
            required_chunks: synth_turn_blob_chunks.clone(),
            turn_blob_chunks: synth_turn_blob_chunks,
            forked_from: Some(fork_origin),
        },
    };
    let head_outbox = hwal_event_to_outbox_record(&head_advance, &now_iso)?;

    db.with_immediate_tx(|tx| {
        tx.insert_turn(&synthesize_turn)?;
        for chunk in &synth_chunk_records {
            tx.upsert_local_chunk(chunk)?;
        }
        tx.upsert_head(&new_head)?;
        let ancestors = tx.get_head_ancestor_step_set(req.session_id, &target_head_id)?;
        new_head.turn_count = ancestors.chain_len;
        tx.upsert_head(&new_head)?;

        tx.insert_snapshot(&snapshot)?;

        if req.mark_sources_synthesized {
            let status_hlc = clock.tick();
            for src in &unique_sources {
                tx.set_head_status(req.session_id, src, HeadStatus::Synthesized, status_hlc)?;
            }
        }

        for audit in &audit_events {
            tx.insert_dlp_audit_event(audit)?;
        }
        tx.enqueue_outbox_event(&head_outbox)?;
        Ok(())
    })?;

    events.push(HumaEvent::HeadForked {
        session_id: req.session_id,
        head_id: target_head_id.clone(),
        forked_from_head_id: primary_source.head_id.clone(),
        reason: ForkReason::Synthesize,
    });
    events.push(HumaEvent::HeadUpdated {
        session_id: req.session_id,
        head_id: target_head_id,
        turns_added: 1,
    });

    Ok(SynthesizeOutcome {
        session_id: req.session_id,
        head: new_head,
        synthesize_turn,
        snapshot,
        pack_hash: pack_receipt.pack_hash,
        events,
    })
}

// ---------------------------------------------------------------------------
// Multi-Head Restore Anti-Overwrite Binding Rule (PHASE1_SPEC.md §6)
// ---------------------------------------------------------------------------

/// Resolves the destination native `conversation_id` for restoring `head` into `target_harness`
/// without ever overwriting another head's local conversation (`PHASE1_SPEC.md` §6).
///
/// Rules:
/// 1. When `!force_new_conversation` and `head.source_conversation_id` is `Some(src)`:
///    - If `(target_harness, src)` is unbound locally, or already bound to THIS exact
///      `(head.session_id, head.head_id)`, reuse `src` and persist the binding.
///    - If `(target_harness, src)` is occupied by a DIFFERENT head or session, derive the
///      deterministic UUIDv5 `derive_fork_conversation_uuid(&head.head_id)` and bind it!
/// 2. When `force_new_conversation == true` or `head.source_conversation_id` is `None`:
///    - Derive `derive_fork_conversation_uuid(&head.head_id)` (ensuring it does not collide with
///      a different bound head) and bind `(target_harness, derived_id) -> (session_id, head_id)`.
pub fn resolve_restore_target_conversation_id(
    db: &V2Database,
    target_harness: HarnessId,
    head: &SessionHead,
    force_new_conversation: bool,
) -> CoreResult<RestoreTargetResolution> {
    let session = db
        .get_session(head.session_id)?
        .ok_or_else(|| CoreError::NotFound {
            entity: "Session",
            id: head.session_id.to_string(),
        })?;

    let src_conv = head
        .source_conversation_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let (target_conversation_id, reused_source_id) = if !force_new_conversation {
        if let Some(src) = src_conv {
            match db.find_binding(target_harness, src)? {
                None => (src.to_string(), true),
                Some(existing)
                    if existing.session_id == head.session_id
                        && existing.head_id == head.head_id =>
                {
                    (src.to_string(), true)
                }
                Some(_) => {
                    let derived = derive_non_colliding_fork_id(db, target_harness, head)?;
                    (derived, false)
                }
            }
        } else {
            let derived = derive_non_colliding_fork_id(db, target_harness, head)?;
            (derived, false)
        }
    } else {
        let derived = derive_non_colliding_fork_id(db, target_harness, head)?;
        (derived, false)
    };

    let binding = LocalHeadBinding {
        harness: target_harness,
        source_conversation_id: target_conversation_id.clone(),
        session_id: head.session_id,
        head_id: head.head_id.clone(),
        bound_project_id: session.project_id,
        last_ingested_mtime_ms: None,
        last_ingested_turn_cnt: head.turn_count,
        bound_at: Utc::now().to_rfc3339(),
    };
    db.upsert_binding(&binding)?;

    Ok(RestoreTargetResolution {
        target_conversation_id,
        reused_source_id,
        binding,
    })
}

fn derive_non_colliding_fork_id(
    db: &V2Database,
    target_harness: HarnessId,
    head: &SessionHead,
) -> CoreResult<String> {
    let base = derive_fork_conversation_uuid(&head.head_id).to_string();
    match db.find_binding(target_harness, &base)? {
        None => Ok(base),
        Some(b) if b.session_id == head.session_id && b.head_id == head.head_id => Ok(base),
        Some(_) => {
            let salted = format!("{}:{}", head.head_id.as_str(), target_harness.as_str());
            Ok(derive_fork_conversation_uuid(salted).to_string())
        }
    }
}

// ---------------------------------------------------------------------------
// Head Snapshot Hydration (Strict & Lazy-Aware)
// ---------------------------------------------------------------------------

/// Hydrates a head's full causal turn chain and snapshot artifacts from SQLite + CAS.
///
/// Returns `Err(CoreError::MissingObject { kind: "chunk" | "blob", hash })` if any non-stripped
/// artifact is unhydrated locally (missing CAS chunks or an unhydrated migrated/remote blob with
/// empty `chunk_hashes`), and `Err(CoreError::CasCorrupt { .. })` if reassembled bytes fail
/// SHA-256 verification.
pub fn hydrate_head_snapshot(
    db: &V2Database,
    cas: &dyn CasStore,
    session_id: SessionId,
    head_id: &HeadId,
) -> CoreResult<HydratedHeadData> {
    hydrate_head_snapshot_with_options(db, cas, session_id, head_id, HydrateOptions::default())
}

/// Hydrates a head's turns and artifacts with configurable lazy-chunk handling.
pub fn hydrate_head_snapshot_with_options(
    db: &V2Database,
    cas: &dyn CasStore,
    session_id: SessionId,
    head_id: &HeadId,
    opts: HydrateOptions,
) -> CoreResult<HydratedHeadData> {
    let session = db
        .get_session(session_id)?
        .ok_or_else(|| CoreError::NotFound {
            entity: "Session",
            id: session_id.to_string(),
        })?;
    let head = db
        .get_head(session_id, head_id)?
        .ok_or_else(|| CoreError::NotFound {
            entity: "SessionHead",
            id: format!("{session_id}/{head_id}"),
        })?;

    let mut turns = db.get_head_turn_chain(session_id, head_id)?;

    // Rehydrate any unhydrated disaggregated Turn blob tokens when backing chunks exist in CAS.
    for turn in &mut turns {
        if turn.content.contains(TURN_BLOB_TOKEN_PREFIX) {
            let (restored, _all_present) = rehydrate_turn_content(&turn.content, cas)?;
            turn.content = restored;
        }
    }

    // Enrich turns with full thinking/tool_calls/metadata from local .hpack batches when available.
    let mut pack_cache: HashMap<ContentHash, HashMap<ContentHash, TurnObject>> = HashMap::new();
    for turn in &mut turns {
        if let Some(ref pack_hash) = turn.pack_hash {
            if !pack_cache.contains_key(pack_hash) {
                let mut turn_map = HashMap::new();
                if let Some(entries) = cas.read_pack(pack_hash.as_str())? {
                    for entry in entries {
                        if entry.kind == PackEntryKind::TurnObject {
                            if let Ok(full_turn) =
                                serde_json::from_slice::<TurnObject>(&entry.payload)
                            {
                                turn_map.insert(full_turn.turn_hash.clone(), full_turn);
                            }
                        }
                    }
                }
                pack_cache.insert(pack_hash.clone(), turn_map);
            }

            if let Some(full) = pack_cache
                .get(pack_hash)
                .and_then(|m| m.get(&turn.turn_hash))
            {
                turn.thinking = full.thinking.clone();
                turn.tool_calls = full.tool_calls.clone();
                turn.metadata = full.metadata.clone();
                if full.code_provenance.is_some() {
                    turn.code_provenance = full.code_provenance.clone();
                }
                if full.usage.is_some() {
                    turn.usage = full.usage.clone();
                }
            }
        }
    }

    let snapshot = match &head.head_snapshot_hash {
        Some(snap_hash) => db.get_snapshot(snap_hash)?,
        None => None,
    };

    let mut artifacts = Vec::new();
    let mut context_markdown = None;

    if let Some(ref snap) = snapshot {
        for entry in &snap.artifacts {
            if entry.dlp_status == DlpStatus::StrippedByPolicy {
                artifacts.push(HydratedArtifactData {
                    relative_path: entry.relative_path.clone(),
                    artifact_kind: entry.artifact_kind,
                    content_sha256: entry.content_sha256.clone(),
                    size_bytes: 0,
                    mime_type: entry.mime_type.clone(),
                    dlp_status: entry.dlp_status,
                    bytes: Vec::new(),
                    hydrated: false,
                    missing_chunks: Vec::new(),
                });
                continue;
            }

            // Unhydrated migrated/remote artifact: `chunk_hashes` is empty on a non-empty blob
            // (matches `export.rs` Case 2). Never pass `&[]` into `read_blob_from_chunks` -> `CasCorrupt`.
            if entry.chunk_hashes.is_empty() && !is_truly_empty_artifact(entry) {
                if !opts.allow_unhydrated_chunks {
                    return Err(CoreError::MissingObject {
                        kind: "blob",
                        hash: entry.content_sha256.to_string(),
                    });
                }
                artifacts.push(HydratedArtifactData {
                    relative_path: entry.relative_path.clone(),
                    artifact_kind: entry.artifact_kind,
                    content_sha256: entry.content_sha256.clone(),
                    size_bytes: entry.size_bytes,
                    mime_type: entry.mime_type.clone(),
                    dlp_status: entry.dlp_status,
                    bytes: Vec::new(),
                    hydrated: false,
                    missing_chunks: Vec::new(),
                });
                continue;
            }

            let missing: Vec<ContentHash> = entry
                .chunk_hashes
                .iter()
                .filter(|h| !cas.has_chunk(h.as_str()))
                .cloned()
                .collect();

            if !missing.is_empty() {
                if !opts.allow_unhydrated_chunks {
                    return Err(CoreError::MissingObject {
                        kind: "chunk",
                        hash: missing[0].to_string(),
                    });
                }
                artifacts.push(HydratedArtifactData {
                    relative_path: entry.relative_path.clone(),
                    artifact_kind: entry.artifact_kind,
                    content_sha256: entry.content_sha256.clone(),
                    size_bytes: entry.size_bytes,
                    mime_type: entry.mime_type.clone(),
                    dlp_status: entry.dlp_status,
                    bytes: Vec::new(),
                    hydrated: false,
                    missing_chunks: missing,
                });
                continue;
            }

            let chunk_strs: Vec<String> = entry
                .chunk_hashes
                .iter()
                .map(ToString::to_string)
                .collect();
            let Some(bytes) = cas.read_blob_from_chunks(&chunk_strs)? else {
                let first_hash = entry
                    .chunk_hashes
                    .first()
                    .map(ToString::to_string)
                    .unwrap_or_default();
                return Err(CoreError::MissingObject {
                    kind: "chunk",
                    hash: first_hash,
                });
            };

            let actual_sha = ContentHash::from_bytes(sha256_bytes(&bytes));
            if actual_sha != entry.content_sha256 {
                return Err(CoreError::CasCorrupt {
                    expected: entry.content_sha256.to_string(),
                    actual: actual_sha.to_string(),
                });
            }

            if entry.artifact_kind == ArtifactKind::Context && entry.relative_path == "context.md" {
                if let Ok(text) = String::from_utf8(bytes.clone()) {
                    context_markdown = Some(text);
                }
            }

            artifacts.push(HydratedArtifactData {
                relative_path: entry.relative_path.clone(),
                artifact_kind: entry.artifact_kind,
                content_sha256: entry.content_sha256.clone(),
                size_bytes: bytes.len() as u64,
                mime_type: entry.mime_type.clone(),
                dlp_status: entry.dlp_status,
                bytes,
                hydrated: true,
                missing_chunks: Vec::new(),
            });
        }
    }

    Ok(HydratedHeadData {
        session,
        head,
        snapshot,
        turns,
        artifacts,
        context_markdown,
    })
}

// ---------------------------------------------------------------------------
// Internal Device Affinity, Prefix Matching, DLP & Chunk Helpers
// ---------------------------------------------------------------------------

struct AffinityRoute {
    session_id: SessionId,
    head_id: HeadId,
    existing_session: Option<Session>,
    existing_head: Option<SessionHead>,
    starting_tip_turn_hash: Option<ContentHash>,
    forked_from: Option<HeadForkOrigin>,
    created_new_session: bool,
    created_new_head: bool,
}

fn resolve_device_affinity_route(
    db: &V2Database,
    req: &IngestRequest,
    project_id: &ProjectId,
    conv_id: Option<&str>,
    dlp: &dyn DlpScanner,
    dlp_policy: &DlpPolicy,
) -> CoreResult<AffinityRoute> {
    // 2.1: Check local_head_bindings first (covers local sessions & cross-harness checkout continuations).
    if let Some(cid) = conv_id {
        if let Some(binding) = db.find_binding(req.harness, cid)? {
            let existing_session = db.get_session(binding.session_id)?;
            let existing_head = db.get_head(binding.session_id, &binding.head_id)?;
            if let (Some(sess), Some(head)) = (existing_session, existing_head) {
                return Ok(AffinityRoute {
                    session_id: binding.session_id,
                    head_id: binding.head_id,
                    starting_tip_turn_hash: head.tip_turn_hash.clone(),
                    existing_session: Some(sess),
                    existing_head: Some(head),
                    forked_from: None,
                    created_new_session: false,
                    created_new_head: false,
                });
            }
        }

        // 2.2: No local binding — search session_heads for same (project_id, harness, source_conversation_id).
        let candidate_heads =
            db.find_heads_by_project_and_conversation(project_id, req.harness, cid)?;
        if !candidate_heads.is_empty() {
            // 2.2a: Reuse head owned by the current device (rehydrating local_head_bindings).
            if let Some(local_head) = candidate_heads
                .iter()
                .find(|h| h.owner_device_id == req.device_id)
                .cloned()
            {
                let sess = db.get_session(local_head.session_id)?;
                return Ok(AffinityRoute {
                    session_id: local_head.session_id,
                    head_id: local_head.head_id.clone(),
                    starting_tip_turn_hash: local_head.tip_turn_hash.clone(),
                    existing_session: sess,
                    existing_head: Some(local_head),
                    forked_from: None,
                    created_new_session: false,
                    created_new_head: false,
                });
            }

            // 2.2b: Remote head from another device owns (harness, conv_id) -> concurrent fork under SAME session_id!
            let remote_head = candidate_heads[0].clone();
            let sess = db.get_session(remote_head.session_id)?;
            let common_turn_hash = find_latest_common_turn_hash(
                db,
                remote_head.session_id,
                &remote_head.head_id,
                req,
                dlp,
                dlp_policy,
            )?;
            let new_head_id = HeadId::new(&req.device_id, req.harness, &short_fork_nonce());
            let fork_origin = HeadForkOrigin {
                head_id: remote_head.head_id.clone(),
                turn_hash: common_turn_hash.clone(),
                snapshot_hash: remote_head.head_snapshot_hash.clone(),
                reason: ForkReason::ConcurrentContinuation,
            };

            return Ok(AffinityRoute {
                session_id: remote_head.session_id,
                head_id: new_head_id,
                existing_session: sess,
                existing_head: None,
                starting_tip_turn_hash: common_turn_hash,
                forked_from: Some(fork_origin),
                created_new_session: false,
                created_new_head: true,
            });
        }

        // 2.3: Check if an origin session already exists (e.g. session_upsert arrived before head_advance)
        // or derive deterministic UUIDv7 so offline dual-PC cold-start converges onto one session_id!
        let existing_origin_session =
            db.find_session_by_origin(project_id, req.harness, cid)?;
        let session_id = if let Some(ref s) = existing_origin_session {
            s.session_id
        } else {
            let created_ms = resolve_deterministic_created_at_ms(req);
            SessionId::deterministic_v7(created_ms, project_id, req.harness, cid)
        };
        let existing_session = match existing_origin_session {
            Some(s) => Some(s),
            None => db.get_session(session_id)?,
        };

        if existing_session.is_some() {
            let existing_heads = db.list_heads(session_id)?;
            if let Some(remote_head) = existing_heads
                .iter()
                .find(|h| h.owner_device_id != req.device_id)
                .cloned()
            {
                let common_turn_hash = find_latest_common_turn_hash(
                    db,
                    session_id,
                    &remote_head.head_id,
                    req,
                    dlp,
                    dlp_policy,
                )?;
                let new_head_id = HeadId::new(&req.device_id, req.harness, &short_fork_nonce());
                let fork_origin = HeadForkOrigin {
                    head_id: remote_head.head_id.clone(),
                    turn_hash: common_turn_hash.clone(),
                    snapshot_hash: remote_head.head_snapshot_hash.clone(),
                    reason: ForkReason::ConcurrentContinuation,
                };
                return Ok(AffinityRoute {
                    session_id,
                    head_id: new_head_id,
                    existing_session,
                    existing_head: None,
                    starting_tip_turn_hash: common_turn_hash,
                    forked_from: Some(fork_origin),
                    created_new_session: false,
                    created_new_head: true,
                });
            }
        }

        let head_id = HeadId::new(&req.device_id, req.harness, "main");
        return Ok(AffinityRoute {
            session_id,
            head_id,
            created_new_session: existing_session.is_none(),
            existing_session,
            existing_head: None,
            starting_tip_turn_hash: None,
            forked_from: None,
            created_new_head: true,
        });
    }

    // 2.4: No native conversation_id -> brand-new random UUIDv7 session (zero title collisions!).
    let session_id = SessionId::new_random_v7();
    let head_id = HeadId::new(&req.device_id, req.harness, "main");
    Ok(AffinityRoute {
        session_id,
        head_id,
        existing_session: None,
        existing_head: None,
        starting_tip_turn_hash: None,
        forked_from: None,
        created_new_session: true,
        created_new_head: true,
    })
}

/// Computes `latest_common_turn_hash(remote_head, exported.turns)` by walking `remote_head`'s
/// causal ancestry from root and matching deterministic sanitized `TurnHash`es prefix-by-prefix.
fn find_latest_common_turn_hash(
    db: &V2Database,
    session_id: SessionId,
    remote_head_id: &HeadId,
    req: &IngestRequest,
    dlp: &dyn DlpScanner,
    dlp_policy: &DlpPolicy,
) -> CoreResult<Option<ContentHash>> {
    let remote_chain = db.get_head_turn_chain(session_id, remote_head_id)?;
    if remote_chain.is_empty() || req.turns.is_empty() {
        return Ok(None);
    }

    let mut last_common: Option<ContentHash> = None;
    for (idx, input_turn) in req.turns.iter().enumerate() {
        if idx >= remote_chain.len() {
            break;
        }
        let st = sanitize_turn_fields(input_turn, dlp, dlp_policy);
        if st.blocked {
            break;
        }
        let candidate_hash = hash_turn(&TurnHashInput {
            session_id,
            parent_turn_ids: last_common.clone().into_iter().collect(),
            step_index: input_turn.step_index,
            role: input_turn.role,
            turn_type: input_turn.turn_type,
            source_harness: req.harness,
            content: st.content,
            thinking: st.thinking,
            tool_calls: st.tool_calls,
            created_at: input_turn.created_at.clone(),
        })?;
        if candidate_hash == remote_chain[idx].turn_hash {
            last_common = Some(candidate_hash);
        } else {
            break;
        }
    }

    Ok(last_common)
}

fn resolve_deterministic_created_at_ms(req: &IngestRequest) -> u64 {
    if let Some(first_turn) = req.turns.first() {
        if let Some(ms) = parse_rfc3339_ms(&first_turn.created_at) {
            return ms;
        }
    }
    if let Some(ms) = parse_rfc3339_ms(&req.created_at) {
        return ms;
    }
    current_wall_ms()
}

fn parse_rfc3339_ms(raw: &str) -> Option<u64> {
    DateTime::parse_from_rfc3339(raw.trim())
        .ok()
        .map(|dt| dt.timestamp_millis().max(0) as u64)
}

fn short_fork_nonce() -> String {
    let simple = Uuid::now_v7().simple().to_string();
    format!("fork-{}", &simple[simple.len() - 8..])
}

struct SanitizedTurnData {
    content: String,
    thinking: Option<String>,
    tool_calls: Vec<ToolCall>,
    metadata: Option<Value>,
    findings: Vec<DlpFinding>,
    redaction_count: u32,
    blocked: bool,
}

fn sanitize_turn_fields(
    turn: &IngestTurn,
    dlp: &dyn DlpScanner,
    policy: &DlpPolicy,
) -> SanitizedTurnData {
    let mut findings_map: BTreeMap<String, DlpFinding> = BTreeMap::new();
    let mut redaction_count = 0u32;
    let mut blocked = false;

    let content_res = dlp.sanitize_text(&turn.content, policy);
    redaction_count = redaction_count.saturating_add(content_res.redaction_count);
    blocked |= content_res.blocked;
    merge_findings(&mut findings_map, content_res.findings);

    let thinking = turn.thinking.as_ref().map(|t| {
        let res = dlp.sanitize_text(t, policy);
        redaction_count = redaction_count.saturating_add(res.redaction_count);
        blocked |= res.blocked;
        merge_findings(&mut findings_map, res.findings);
        res.sanitized
    });

    let mut tool_calls = Vec::with_capacity(turn.tool_calls.len());
    for tc in &turn.tool_calls {
        let arguments = tc.arguments.as_ref().map(|v| {
            sanitize_json_value(
                v,
                dlp,
                policy,
                &mut findings_map,
                &mut redaction_count,
                &mut blocked,
            )
        });
        let output = tc.output.as_ref().map(|v| {
            sanitize_json_value(
                v,
                dlp,
                policy,
                &mut findings_map,
                &mut redaction_count,
                &mut blocked,
            )
        });
        let error = tc.error.as_ref().map(|e| {
            let res = dlp.sanitize_text(e, policy);
            redaction_count = redaction_count.saturating_add(res.redaction_count);
            blocked |= res.blocked;
            merge_findings(&mut findings_map, res.findings);
            res.sanitized
        });
        tool_calls.push(ToolCall {
            id: tc.id.clone(),
            name: tc.name.clone(),
            arguments,
            output,
            error,
        });
    }

    let metadata = turn.metadata.as_ref().map(|v| {
        sanitize_json_value(
            v,
            dlp,
            policy,
            &mut findings_map,
            &mut redaction_count,
            &mut blocked,
        )
    });

    SanitizedTurnData {
        content: content_res.sanitized,
        thinking,
        tool_calls,
        metadata,
        findings: findings_map.into_values().collect(),
        redaction_count,
        blocked,
    }
}

fn sanitize_json_value(
    val: &Value,
    dlp: &dyn DlpScanner,
    policy: &DlpPolicy,
    findings_map: &mut BTreeMap<String, DlpFinding>,
    redaction_count: &mut u32,
    blocked: &mut bool,
) -> Value {
    match val {
        Value::String(s) => {
            let res = dlp.sanitize_text(s, policy);
            *redaction_count = redaction_count.saturating_add(res.redaction_count);
            *blocked |= res.blocked;
            merge_findings(findings_map, res.findings);
            Value::String(res.sanitized)
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| {
                    sanitize_json_value(item, dlp, policy, findings_map, redaction_count, blocked)
                })
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                let key_res = dlp.sanitize_text(k, policy);
                *redaction_count = redaction_count.saturating_add(key_res.redaction_count);
                *blocked |= key_res.blocked;
                merge_findings(findings_map, key_res.findings);
                out.insert(
                    key_res.sanitized,
                    sanitize_json_value(v, dlp, policy, findings_map, redaction_count, blocked),
                );
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn merge_findings(acc: &mut BTreeMap<String, DlpFinding>, incoming: Vec<DlpFinding>) {
    for f in incoming {
        acc.entry(f.rule_id.clone())
            .and_modify(|cur| cur.match_count = cur.match_count.saturating_add(f.match_count))
            .or_insert(f);
    }
}

fn first_rule_id(findings: &[DlpFinding]) -> String {
    findings
        .first()
        .map(|f| f.rule_id.clone())
        .unwrap_or_else(|| "dlp-policy".to_string())
}

fn record_blocked_audit(
    db: &V2Database,
    session_id: SessionId,
    head_id: &HeadId,
    target_kind: DlpTargetKind,
    target_ref: &str,
    findings: &[DlpFinding],
    now_iso: &str,
) {
    if findings.is_empty() {
        let _ = db.insert_dlp_audit_event(&DlpAuditEvent {
            id: None,
            session_id,
            head_id: head_id.clone(),
            target_kind,
            target_ref: target_ref.to_string(),
            rule_id: "dlp-policy".to_string(),
            action_taken: DlpActionTaken::Blocked,
            match_count: 1,
            created_at: now_iso.to_string(),
        });
        return;
    }

    for f in findings {
        let _ = db.insert_dlp_audit_event(&DlpAuditEvent {
            id: None,
            session_id,
            head_id: head_id.clone(),
            target_kind,
            target_ref: target_ref.to_string(),
            rule_id: f.rule_id.clone(),
            action_taken: DlpActionTaken::Blocked,
            match_count: f.match_count,
            created_at: now_iso.to_string(),
        });
    }
}

fn sanitize_artifact_relative_path(raw: &str) -> CoreResult<String> {
    let normalized = raw.trim().replace('\\', "/");
    if normalized.is_empty() || normalized.starts_with('/') {
        return Err(CoreError::InvalidIdentifier {
            kind: "ArtifactPath",
            value: raw.to_string(),
            reason: "artifact path must be non-empty and relative".to_string(),
        });
    }
    let mut parts = Vec::new();
    for seg in normalized.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                return Err(CoreError::InvalidIdentifier {
                    kind: "ArtifactPath",
                    value: raw.to_string(),
                    reason: "artifact path must not contain '..' traversal".to_string(),
                });
            }
            s if s.chars().any(|c| c.is_control()) => {
                return Err(CoreError::InvalidIdentifier {
                    kind: "ArtifactPath",
                    value: raw.to_string(),
                    reason: "artifact path contains control characters".to_string(),
                });
            }
            s => parts.push(s),
        }
    }
    if parts.is_empty() {
        return Err(CoreError::InvalidIdentifier {
            kind: "ArtifactPath",
            value: raw.to_string(),
            reason: "artifact path resolved to empty".to_string(),
        });
    }
    Ok(parts.join("/"))
}

fn store_blob_and_collect_chunks(
    cas: &dyn CasStore,
    bytes: &[u8],
    now_iso: &str,
    chunk_records: &mut Vec<LocalChunkRecord>,
    required_chunks: &mut BTreeSet<ContentHash>,
) -> CoreResult<crate::traits::ChunkedBlobReceipt> {
    let receipt = cas.put_blob_chunked(bytes)?;
    let ranges = fastcdc_chunk_ranges(bytes);
    let chunk_count = receipt.chunk_hashes.len().max(1) as u64;
    let avg_wire = receipt.total_wire_bytes / chunk_count;

    for (idx, hash) in receipt.chunk_hashes.iter().enumerate() {
        let raw_len = ranges
            .get(idx)
            .map(|(_, len)| *len as u64)
            .unwrap_or(receipt.total_raw_bytes);
        let wire_len = if receipt.chunk_hashes.len() == 1 {
            receipt.total_wire_bytes
        } else {
            avg_wire.max(1)
        };
        required_chunks.insert(hash.clone());
        chunk_records.push(LocalChunkRecord {
            chunk_hash: hash.clone(),
            raw_bytes: raw_len,
            wire_bytes: wire_len,
            cached_locally: true,
            last_accessed_at: now_iso.to_string(),
            created_at: now_iso.to_string(),
        });
    }
    Ok(receipt)
}
