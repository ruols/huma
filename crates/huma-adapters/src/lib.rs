//! Huma v2 Pure-Rust Harness Adapters (`PHASE1_SPEC.md` §5.2 & §7).
//!
//! Exposes the canonical [`HarnessAdapter`] trait, environment & snapshot DTOs,
//! [`AdapterRegistry`], and module boundaries for generic drivers ([`generic`]),
//! Tier 1 flagship native adapters ([`tier1`]), and Tier 2 full-parity adapters ([`tier2`]).

pub mod bridge;
pub mod error;
pub mod generic;
pub mod registry;
pub mod tier1;
pub mod tier2;
pub mod types;

pub use bridge::{
    exported_artifact_to_ingest_artifact, exported_session_to_ingest_request,
    exported_turn_to_ingest_turn, extract_native_parent_turn_id, extract_native_turn_id,
    extract_session_metadata, extract_session_metadata_from_data,
    hydrated_artifact_data_to_artifact, hydrated_head_data_to_branch_head,
    hydrated_head_data_to_snapshot, hydrated_head_data_to_snapshot_with_options,
    strip_snapshot_usage, ExportedSessionMetadata, HydrateBridgeOptions, IngestBridgeOptions,
    BRIDGE_SESSION_METADATA_ARTIFACT_PATH, META_NATIVE_PARENT_TURN_ID_KEY,
    META_NATIVE_TURN_ID_KEY, META_SESSION_METADATA_KEY,
};
pub use error::{AdapterError, AdapterResult};
pub use generic::utils::{is_generic_placeholder_title, is_redundant_prefix_title};
pub use registry::AdapterRegistry;
pub use tier1::antigravity::{
    is_antigravity_language_server_running, prune_antigravity_summary_entries,
    read_antigravity_project_names, read_antigravity_sqlite_step_count,
    read_antigravity_sqlite_step_count_from_bytes, reconcile_antigravity_mirrored_summaries,
    reconcile_antigravity_mirrored_summaries_full,
    reconcile_antigravity_mirrored_summaries_full_in_dirs,
    reconcile_antigravity_mirrored_summaries_full_with_options,
    reconcile_antigravity_mirrored_summaries_in_dir,
    reconcile_antigravity_mirrored_summaries_with_options, resolve_antigravity_project_name_map,
    AntigravityProtoReconcileReport, AntigravityReconcileInput, CLI_SUMMARIES_PROTO_FILENAME,
    DESKTOP_SUMMARIES_PROTO_FILENAME,
};
pub use types::{
    AdapterEnv, ExportOptions, ExportedArtifact, ExportedSession, ExportedTurn, HarnessAdapter,
    HarnessDetection, HydratedArtifact, HydratedBranchHead, HydratedHeadSnapshot, ListFilter,
    LiveSessionSummary, RestoreMode, RestoreOptions, RestoreResult,
};

#[cfg(test)]
mod tests {
    use super::*;
    use huma_core::ids::HarnessId;
    use std::path::PathBuf;
    use std::sync::Arc;

    struct DummyAdapter;

    #[async_trait::async_trait]
    impl HarnessAdapter for DummyAdapter {
        fn id(&self) -> HarnessId {
            HarnessId::Manual
        }

        fn display_name(&self) -> &'static str {
            "Manual"
        }

        async fn detect(&self, env: &AdapterEnv) -> AdapterResult<HarnessDetection> {
            Ok(HarnessDetection {
                harness: self.id(),
                display_name: self.display_name().to_string(),
                detected: true,
                data_dir: Some(env.home_dir.clone()),
                details: None,
            })
        }

        async fn list_sessions(&self, _filter: &ListFilter) -> AdapterResult<Vec<LiveSessionSummary>> {
            Ok(Vec::new())
        }

        async fn export_session(
            &self,
            conversation_id: &str,
            _opts: &ExportOptions,
        ) -> AdapterResult<ExportedSession> {
            Err(AdapterError::ConversationNotFound {
                harness: self.id(),
                conversation_id: conversation_id.to_string(),
            })
        }

        async fn restore_head(
            &self,
            _snapshot: &HydratedHeadSnapshot,
            opts: &RestoreOptions,
        ) -> AdapterResult<RestoreResult> {
            Ok(RestoreResult {
                harness: self.id(),
                mode: opts.mode,
                conversation_id: opts.target_conversation_id.clone(),
                native_path: None,
                backup_path: None,
                handoff_path: None,
                launch_command: None,
                instructions: "Manual restore".to_string(),
                warnings: Vec::new(),
            })
        }
    }

    #[tokio::test]
    async fn adapter_registry_and_env_tcc_guard_work() {
        let mut reg = AdapterRegistry::new();
        assert!(reg.is_empty());
        reg.register(Arc::new(DummyAdapter));
        assert_eq!(reg.len(), 1);
        assert!(reg.contains(HarnessId::Manual));

        let env = AdapterEnv::with_home("/Users/jonty")
            .with_macos(true)
            .with_env("CODEX_HOME", "/Users/jonty/.codex");
        assert!(env.is_isolated_home);
        assert!(env.applications_dirs.is_empty());
        assert_eq!(env.env_var("CODEX_HOME").as_deref(), Some("/Users/jonty/.codex"));
        // Hermetic isolated env MUST NOT leak ambient host environment variables
        assert_eq!(env.env_var("PATH"), None);
        assert!(env.is_tcc_protected(PathBuf::from("/Users/jonty/Documents/proj")));
        assert!(!env.is_tcc_protected(PathBuf::from("/Users/jonty/code/huma")));

        let detected = reg.detect_all(&env).await;
        assert_eq!(detected.len(), 1);
        assert!(detected[0].detected);
        assert_eq!(detected[0].harness, HarnessId::Manual);
    }
}
