//! Huma v2 Pure-Rust Core Engine.
//!
//! Foundational modules (Phase 1 Wave 1):
//! - [`error`]: `CoreError`, `CoreResult`
//! - [`ids`]: `OrgId`, `ProjectId`, `SessionId` (UUIDv7), `HeadId`, `ContentHash`, `HarnessId`
//! - [`tcc`]: Pure-lexical, zero-syscall macOS TCC protection guards
//! - [`fingerprint`]: Git & directory project identity resolution
//! - [`hlc`]: Hybrid Logical Clock (`Hlc`, `HlcClock`) with ±5-minute skew guard
//! - [`hash`]: RFC 8785 canonical JSON & domain-separated SHA-256 helpers
//! - [`model`]: Canonical domain structs & `HWAL1` event wire types
//! - [`traits`]: `DlpScanner`, `KeyProvider`, `CasStore` traits & protocol constants
//!
//! Wave 2 engine modules (clean isolated module boundaries):
//! - [`cas`]: FastCDC v2020 + Zstd + `HPACK1` content-addressed store
//! - [`db`]: SQLite WAL + FTS5 index store (`0001_initial_v2.sql`)
//! - [`ingest`]: Device-affinity ingestion & multi-head fork state machine
//! - [`wal`]: Per-Writer `HWAL1` segment & outbox management
//! - [`dlp`]: Pre-ingestion layered DLP engine
//! - [`crypto`]: Dual-tier `HUMAENC2` envelope encryption & legacy `HUMAENC1`/`HUMACMP1` decoders
//! - [`migrate`]: Git-free `v1 -> v2` lossless migration engine
//! - [`export`]: Human-readable Git layout exporter

pub mod error;
pub mod fingerprint;
pub mod hash;
pub mod hlc;
pub mod ids;
pub mod model;
pub mod tcc;
pub mod traits;

// Wave 2 module boundaries (disjoint ownership per worker, zero merge conflicts)
pub mod cas;
pub mod compact_local;
pub mod crypto;
pub mod db;
pub mod disagg;
pub mod dlp;
pub mod export;
pub mod ingest;
pub mod migrate;
pub mod packfile;
pub mod wal;

pub use compact_local::{
    coalesce_local_storage, coalesce_local_storage_at, repair_missing_local_packs,
    LocalCoalesceOptions, LocalCoalesceReport, MissingPackRepairReport, DEFAULT_KEEP_RECENT_HOURS,
    DEFAULT_MIN_ORPHAN_AGE_SECS,
};
pub use db::{AutoMirrorCandidate, AutoMirrorRecord};
pub use disagg::{
    disaggregate_turn_content, extract_turn_blob_hashes, rehydrate_turn_content, DisaggBlobRef,
    DisaggResult, TURN_BLOB_THRESHOLD_BYTES, TURN_BLOB_TOKEN_PREFIX, TURN_BLOB_TOKEN_SUFFIX,
};
pub use error::{CoreError, CoreResult};
pub use fingerprint::{
    compute_project_id, compute_v1_project_fingerprint, extract_project_name, inspect_git_project,
    normalize_git_remote_url, resolve_harness_logical_project_identity, resolve_project_identity,
    resolve_project_identity_with_options, GitProjectInfo, ProjectIdentity, ResolveProjectOptions,
};
pub use hash::{
    domain_sha256, hash_chunk, hash_pack, hash_snapshot, hash_turn, sha256_bytes, sha256_hex,
    to_canonical_json_bytes, to_canonical_json_string, SnapshotHashInput, TurnHashInput,
    DOMAIN_CHUNK, DOMAIN_PACK, DOMAIN_SNAPSHOT, DOMAIN_TURN,
};
pub use hlc::{
    Hlc, HlcClock, HlcDriftWarning, HlcReceiveOutcome, HLC_ENCODED_LEN, MAX_DRIFT_MS,
    MAX_PHYSICAL_MS,
};
pub use ids::{
    derive_fork_conversation_uuid, display_slugify, sanitize_device_id, ContentHash, HarnessId,
    HeadId, OrgId, ProjectId, SessionId, FORK_CONVERSATION_UUID_NAMESPACE, GLOBAL_PROJECT_ID,
    LOCAL_ORG_ID, SESSION_ID_DOMAIN,
};
pub use model::{
    ArtifactEntry, ArtifactKind, CodeProvenance, DlpActionTaken, DlpAuditEvent, DlpStatus,
    DlpTargetKind, EncTier, ForkReason, HeadForkOrigin, HeadStatus, HumaEvent, HwalEvent,
    HwalEventPayload, HwalSegment, KeyScope, LocalHeadBinding, Project, ProjectKind, Session,
    SessionHead, SessionVisibility, SnapshotKind, SnapshotObject, TagOp, TokenUsage, ToolCall,
    TurnObject, TurnRole, TurnStatus, TurnType, VaultKeyMeta, VaultKeyStatus, HWAL_FORMAT_V1,
};
pub use packfile::{
    decode_packfile_index, decode_text_packfile, encode_mirror_packfile, encode_text_packfile,
    extract_mirror_entry_slice, read_packfile_trailer, EncodedPackfile, PackClass, PackObjectKind,
    PackObjectLoc, PackfileEntryInput, PackfileEntryOutput, PackfileEntrySpan, PackfileIndex,
    HPAK1_DEFAULT_ZSTD_LEVEL, HPAK1_FLAG_MIRROR, HPAK1_HEADER_LEN, HPAK1_MAGIC, HPAK1_TRAILER_LEN,
    HPAK1_TRAILER_MAGIC,
};
pub use tcc::{
    is_macos_tcc_protected_path, is_macos_tcc_protected_path_for,
    is_macos_tcc_protected_raw_or_normalized_for, is_tcc_protected_or_symlink_for,
    normalize_mac_lexical_path, normalize_mac_lexical_path_with_cwd, MACOS_TCC_PROTECTED_SUBDIRS,
};
pub use traits::{
    ActiveDek, CasStore, ChunkedBlobReceipt, DlpBinaryAction, DlpBinaryVerdict, DlpCustomRule,
    DlpFinding, DlpPolicy, DlpScanner, DlpTextResult, KeyProvider, PackEntry, PackEntryKind,
    PackReceipt, FASTCDC_AVG_SIZE, FASTCDC_MAX_SIZE, FASTCDC_MIN_SIZE, HPACK_CODEC_RAW,
    HPACK_CODEC_ZSTD, HPACK_MAGIC, HPACK_VERSION, HUMAENC2_CIPHER_AES_256_GCM, HUMAENC2_COMP_NONE,
    HUMAENC2_COMP_ZSTD, HUMAENC2_MAGIC, HUMAENC2_VERSION,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundled_sqlite_supports_fts5_trigram_for_cjk_and_english() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE VIRTUAL TABLE fts_test USING fts5(content, tokenize = 'trigram');
             INSERT INTO fts_test(content) VALUES ('帮我重构支付模块与登录超时问题');
             INSERT INTO fts_test(content) VALUES ('Implement FastCDC chunk deduplication');",
        )
        .unwrap();

        let zh_hits: i64 = conn
            .query_row(
                "SELECT count(*) FROM fts_test WHERE fts_test MATCH '\"重构支付\"'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(zh_hits, 1);

        let en_hits: i64 = conn
            .query_row(
                "SELECT count(*) FROM fts_test WHERE fts_test MATCH '\"FastCDC\"'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(en_hits, 1);
    }

    #[test]
    fn fastcdc_v2020_chunks_with_protocol_constants() {
        let data = vec![0x42u8; (FASTCDC_AVG_SIZE as usize) * 3];
        let chunker = fastcdc::v2020::FastCDC::new(
            &data,
            FASTCDC_MIN_SIZE,
            FASTCDC_AVG_SIZE,
            FASTCDC_MAX_SIZE,
        );
        let chunks: Vec<_> = chunker.collect();
        let total: usize = chunks.iter().map(|c| c.length).sum();
        assert_eq!(total, data.len());
        assert!(!chunks.is_empty());
    }
}

