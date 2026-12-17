//! Mode A Per-Writer Partitioned WAL [`SyncCatalog`] implementation (`ARCHITECTURE_V2.md` §5.2,
//! ADR-7).
//!
//! - **`push_events`**: Strictly Append-Only (0 locks, 0 conditional puts, 0 deletes, 0 `exists()` calls).
//! - **`pull_events`**: Cold start from highest valid numbered `.hepoch` baseline (compatible with
//!   non-CAS backends like Google Drive & rclone) + incremental `cursor.json` fast-skip.
//! - **`compact_explicit`**: User-triggered immutable `.hepoch` baseline generation (Zstd level 9
//!   default, supports `dry_run: true`, NEVER deletes WAL segments).
//! - **`gc_explicit`**: User-triggered 7-day grace-period deletion of superseded WALs & orphan
//!   chunks (supports `dry_run: true`).

use crate::mode_a::codec::VaultEncryptionConfig;
use crate::mode_a::layout::{
    self, EpochDocument, ParsedEpochKey, ParsedWalKey, VaultManifest, WriterCursor, CHUNKS_PREFIX,
    EPOCHS_PREFIX, HEPOCH_FORMAT_V1, PACKFILES_PREFIX, VAULT_MANIFEST_KEY, WRITERS_PREFIX,
};
use crate::{
    CompactOptions, CompactReport, GcOptions, GcReport, ObjectMeta, ObjectPayload, ObjectStore,
    PullBatch, PushAck, PushBatch, PutOptions, RemoteKind, StorageError, StorageResult,
    SyncCatalog, SyncCursorSet,
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures_util::stream::{self, StreamExt, TryStreamExt};
use huma_core::cas::{decode_hchk1, decode_hpack1};
use huma_core::error::CoreError;
use huma_core::hash::{hash_chunk, sha256_hex};
use huma_core::hlc::Hlc;
use huma_core::ids::{ContentHash, HarnessId, ProjectId, SessionId};
use huma_core::model::{HwalEvent, HwalEventPayload, HwalSegment, ProjectKind, TagOp};
use huma_core::packfile::{
    decode_text_packfile, encode_mirror_packfile, encode_text_packfile, extract_mirror_entry_slice,
    PackClass, PackObjectKind, PackObjectLoc, PackfileEntryInput, PackfileEntryOutput,
    HPAK1_DEFAULT_ZSTD_LEVEL,
};
use huma_core::wal::{deserialize_hwal_segment, serialize_hwal_segment};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

const DEFAULT_CONCURRENCY: usize = 8;
const DEFAULT_WAL_ZSTD_LEVEL: i32 = 3;
/// Small L0 `Text` `.hpak` threshold (`< 2 MiB`) eligible for LSM L0 → L1 consolidation on compact.
const L0_TEXT_COMPACT_MAX_BYTES: u64 = 2 * 1024 * 1024;
/// Minimum number of small L0 `Text` `.hpak` files required before triggering L0 → L1 merge.
const MIN_L0_PACKFILES_FOR_CONSOLIDATION: usize = 2;
/// Target uncompressed bundle payload size (`6 MiB`, yielding ~4–8 MiB L1 `Text` packfiles).
const L1_TEXT_TARGET_RAW_BYTES: usize = 6 * 1024 * 1024;

/// Tuning options for [`ModeACatalog`].
#[derive(Debug, Clone)]
pub struct ModeACatalogOptions {
    pub concurrency: usize,
    pub wal_zstd_level: i32,
}

impl Default for ModeACatalogOptions {
    fn default() -> Self {
        Self {
            concurrency: DEFAULT_CONCURRENCY,
            wal_zstd_level: DEFAULT_WAL_ZSTD_LEVEL,
        }
    }
}

/// Pulled [`HwalEvent`] annotated with its originating `writer_device_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PulledEventWithWriter {
    pub writer_device_id: String,
    pub event: HwalEvent,
}

/// A single discovered unapplied writer WAL file ready to batch-fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingWalSpec {
    pub writer_device_id: String,
    pub filename: String,
    pub key: String,
    pub hlc_max: Hlc,
    pub size_bytes: u64,
}

/// Discovery snapshot returned by [`ModeACatalog::discover_pull_work`] after listing
/// `v2/epochs/` and `v2/writers/` concurrently.
#[derive(Debug, Clone)]
pub struct PullDiscovery {
    /// Newer valid `.hepoch` baseline (and its remote wire size in bytes), if present.
    pub latest_epoch: Option<(ParsedEpochKey, EpochDocument, u64)>,
    /// Unapplied per-writer `.hwal` segments strictly newer than each writer's effective
    /// watermark, ordered monotonically by `(writer_device_id, filename)`.
    pub pending_wals: Vec<PendingWalSpec>,
    /// Count of distinct remote writer devices contributing events to this pull.
    pub remote_devices: usize,
}

/// A decoded `.hwal` segment retaining its exact originating `(writer_device_id, filename)`.
#[derive(Debug, Clone)]
pub struct PulledWalSegment {
    pub writer_device_id: String,
    pub filename: String,
    pub wire_bytes: u64,
    pub segment: HwalSegment,
}

/// Detailed pull result preserving per-event `writer_device_id` attribution and `HPAK1`
/// packfile object locators for [`crate::mode_a::ModeASyncEngine`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DetailedPullBatch {
    pub events: Vec<PulledEventWithWriter>,
    pub object_locations: Vec<PackObjectLoc>,
    pub updated_cursors: SyncCursorSet,
    pub has_more: bool,
}

/// Detailed push result including exact cloud wire bytes written and any `HPAK1` packfile
/// object locators committed during `push_events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetailedPushAck {
    pub ack: PushAck,
    pub wire_bytes_uploaded: u64,
    pub uploaded_locations: Vec<PackObjectLoc>,
}

/// Packfile fetch descriptor pairing strictly required chunk locators with optional sibling
/// chunks residing in the same immutable [`PackClass::Mirror`] `.hpak` for opportunistic caching.
#[derive(Debug, Clone)]
pub struct MirrorPackfileFetchGroup {
    pub packfile_key: String,
    pub required_locs: Vec<PackObjectLoc>,
    pub sibling_locs: Vec<PackObjectLoc>,
}

/// Mode A Zero-Server Per-Writer WAL [`SyncCatalog`] backed by any [`ObjectStore`].
pub struct ModeACatalog {
    store: Arc<dyn ObjectStore>,
    encryption: VaultEncryptionConfig,
    options: ModeACatalogOptions,
    verified_vault: RwLock<Option<VaultManifest>>,
    /// Singleflight guard ensuring concurrent cold calls to `ensure_vault_manifest` issue at
    /// most one `v2/vault.json` remote read/write instead of spawning N parallel subprocesses.
    vault_verify_lock: Mutex<()>,
    /// In-memory set of object keys known to exist on the remote (avoids redundant uploads
    /// without ever issuing remote `exists()` calls).
    known_remote_keys: RwLock<HashSet<String>>,
}

impl std::fmt::Debug for ModeACatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModeACatalog")
            .field("store_kind", &self.store.kind())
            .field("encryption", &self.encryption)
            .field("options", &self.options)
            .finish()
    }
}

impl ModeACatalog {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self::with_encryption(store, VaultEncryptionConfig::Plaintext)
    }

    pub fn with_encryption(
        store: Arc<dyn ObjectStore>,
        encryption: VaultEncryptionConfig,
    ) -> Self {
        Self::with_options(store, encryption, ModeACatalogOptions::default())
    }

    pub fn with_options(
        store: Arc<dyn ObjectStore>,
        encryption: VaultEncryptionConfig,
        mut options: ModeACatalogOptions,
    ) -> Self {
        if options.concurrency == 0 {
            options.concurrency = DEFAULT_CONCURRENCY;
        }
        Self {
            store,
            encryption,
            options,
            verified_vault: RwLock::new(None),
            vault_verify_lock: Mutex::new(()),
            known_remote_keys: RwLock::new(HashSet::new()),
        }
    }

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    pub fn encryption(&self) -> &VaultEncryptionConfig {
        &self.encryption
    }

    pub fn concurrency(&self) -> usize {
        self.options.concurrency
    }

    /// Returns the effective upload concurrency for this store, applying a conservative cap (`<= 4`)
    /// for rate-limited backends such as `rclone://` and Google Drive.
    fn effective_upload_concurrency(&self) -> usize {
        let base = self.options.concurrency.max(1);
        match self.store.kind() {
            RemoteKind::Rclone | RemoteKind::GDrive => base.min(4),
            _ => base,
        }
    }

    /// Returns the effective download concurrency for this store, applying a conservative cap
    /// (`<= 4`) for rate-limited backends such as `rclone://` and Google Drive.
    pub fn effective_download_concurrency(&self) -> usize {
        let base = self.options.concurrency.max(1);
        match self.store.kind() {
            RemoteKind::Rclone | RemoteKind::GDrive => base.min(4),
            _ => base,
        }
    }

    /// Seeds keys already known to exist on the remote (e.g. from local SQLite `remote_objects`).
    pub async fn seed_known_remote_keys<I>(&self, keys: I)
    where
        I: IntoIterator<Item = String>,
    {
        let mut guard = self.known_remote_keys.write().await;
        guard.extend(keys);
    }

    /// Fetches and parses `v2/vault.json` directly from the underlying [`ObjectStore`], if present.
    pub async fn fetch_vault_manifest(&self) -> StorageResult<Option<VaultManifest>> {
        let Some(payload) = self.store.get(VAULT_MANIFEST_KEY).await? else {
            return Ok(None);
        };
        let manifest: VaultManifest = serde_json::from_slice(&payload.bytes)?;
        Ok(Some(manifest))
    }

    /// Ensures `v2/vault.json` matches this client's encryption mode (creating it on first push
    /// when `allow_create == true`). Prevents plaintext leakage into encrypted vaults and catches
    /// wrong passphrases/keys immediately before any objects are written or read.
    ///
    /// Serialized via `vault_verify_lock` (singleflight) so concurrent operations on a cold
    /// `ModeACatalog` never spawn duplicate parallel `v2/vault.json` fetches.
    async fn ensure_vault_manifest(&self, allow_create: bool) -> StorageResult<Option<VaultManifest>> {
        if let Some(cached) = self.verified_vault.read().await.clone() {
            return Ok(Some(cached));
        }

        let _verify_guard = self.vault_verify_lock.lock().await;
        if let Some(cached) = self.verified_vault.read().await.clone() {
            return Ok(Some(cached));
        }

        if let Some(existing) = self.fetch_vault_manifest().await? {
            self.encryption.validate_manifest(&existing).await?;
            *self.verified_vault.write().await = Some(existing.clone());
            return Ok(Some(existing));
        }

        if !allow_create {
            return Ok(None);
        }

        let manifest = self.encryption.build_initial_manifest().await?;
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        let opts = PutOptions {
            content_type: Some("application/json".to_string()),
            if_none_match: false,
            if_match: None,
            metadata: BTreeMap::new(),
        };
        self.store.put(VAULT_MANIFEST_KEY, bytes, opts).await?;
        *self.verified_vault.write().await = Some(manifest.clone());
        Ok(Some(manifest))
    }

    /// Reads and parses a specific writer's `v2/writers/<deviceId>/cursor.json` pointer.
    pub async fn read_writer_cursor(&self, writer_device_id: &str) -> StorageResult<Option<WriterCursor>> {
        let key = layout::writer_cursor_key(writer_device_id)?;
        let Some(payload) = self.store.get(&key).await? else {
            return Ok(None);
        };
        let cursor: WriterCursor = serde_json::from_slice(&payload.bytes)?;
        Ok(Some(cursor))
    }

    /// Pushes a batch strictly append-only using `HPAK1` packfiles by default and returns
    /// [`PushAck`], total cloud wire bytes, and committed [`PackObjectLoc`] entries.
    pub async fn push_events_detailed(&self, batch: PushBatch) -> StorageResult<DetailedPushAck> {
        self.push_events_detailed_with_packfiles(batch, true).await
    }

    /// Pushes a batch strictly append-only, bundling uncached objects into `HPAK1` `Text` +
    /// `Mirror` packfiles when `use_packfiles == true` (and `!batch.events.is_empty()`), or
    /// uploading legacy loose `v2/objects/` files when `use_packfiles == false`.
    pub async fn push_events_detailed_with_packfiles(
        &self,
        batch: PushBatch,
        use_packfiles: bool,
    ) -> StorageResult<DetailedPushAck> {
        let writer_id = layout::validate_writer_device_id(&batch.writer_device_id)?.to_string();
        self.ensure_vault_manifest(true).await?;

        if !use_packfiles || batch.events.is_empty() {
            return self.push_events_loose(writer_id, batch).await;
        }

        let mut events = batch.events;
        events.sort_by(|a, b| a.hlc.cmp(&b.hlc).then_with(|| a.event_id.cmp(&b.event_id)));
        let accepted_event_ids: Vec<Uuid> = events.iter().map(|e| e.event_id).collect();
        let hlc_max = events
            .iter()
            .map(|e| e.hlc)
            .max()
            .unwrap_or_else(|| Hlc::zero([0u8; 8]));

        // Identify disaggregated TurnBlob chunk hashes so they are co-bundled into the solid
        // `Text` `.hpak` (downloaded immediately for FTS5 search) while heavy NativeMirror chunks
        // go into the Range-addressable `Mirror` `.hpak`.
        let mut turn_blob_hashes: HashSet<ContentHash> = HashSet::new();
        for ev in &events {
            if let HwalEventPayload::HeadAdvance {
                turn_blob_chunks, ..
            } = &ev.payload
            {
                turn_blob_hashes.extend(turn_blob_chunks.iter().cloned());
            }
        }

        let mut deduped_objects = 0usize;
        let mut batch_seen: HashSet<String> = HashSet::new();
        let mut logical_keys_to_mark: Vec<String> = Vec::new();
        let mut text_entries: Vec<PackfileEntryInput> = Vec::new();
        let mut mirror_raw_chunks: Vec<(ContentHash, Vec<u8>)> = Vec::new();

        {
            let known = self.known_remote_keys.read().await;
            for (pack_hash, wire_bytes) in batch.packs {
                let logical_key = layout::pack_key(&pack_hash);
                if known.contains(&logical_key) || !batch_seen.insert(logical_key.clone()) {
                    deduped_objects += 1;
                    continue;
                }
                let raw_bytes = wire_bytes.len() as u64;
                logical_keys_to_mark.push(logical_key);
                text_entries.push(PackfileEntryInput {
                    kind: PackObjectKind::Pack,
                    hash: pack_hash.to_string(),
                    bytes: wire_bytes,
                    raw_bytes,
                });
            }
            for (chunk_hash, wire_bytes) in batch.chunks {
                let logical_key = layout::chunk_key(&chunk_hash);
                if known.contains(&logical_key) || !batch_seen.insert(logical_key.clone()) {
                    deduped_objects += 1;
                    continue;
                }
                logical_keys_to_mark.push(logical_key);
                if turn_blob_hashes.contains(&chunk_hash) {
                    let raw_bytes = wire_bytes.len() as u64;
                    text_entries.push(PackfileEntryInput {
                        kind: PackObjectKind::TurnBlob,
                        hash: chunk_hash.to_string(),
                        bytes: wire_bytes,
                        raw_bytes,
                    });
                } else {
                    mirror_raw_chunks.push((chunk_hash, wire_bytes));
                }
            }
        }

        let effective_concurrency = self.effective_upload_concurrency();
        let mut packfile_put_items: Vec<(String, Vec<u8>, PutOptions)> = Vec::new();
        let mut object_locations: Vec<PackObjectLoc> = Vec::new();

        // 1. Solid Zstd `Text` `.hpak`: `.hpack` packs + disaggregated `TurnBlob` chunks -> 1 PUT!
        if !text_entries.is_empty() {
            text_entries.sort_by(|a, b| {
                a.kind
                    .as_str()
                    .cmp(b.kind.as_str())
                    .then_with(|| a.hash.cmp(&b.hash))
            });
            let encoded_text = encode_text_packfile(&text_entries, HPAK1_DEFAULT_ZSTD_LEVEL)?;
            let encrypted_text = self.encryption.encode_cas_object(&encoded_text.bytes).await?;
            let text_len = u32::try_from(encrypted_text.len()).map_err(|_| {
                StorageError::Serialization(format!(
                    "encoded Text packfile size {} exceeds u32::MAX",
                    encrypted_text.len()
                ))
            })?;
            let text_hash = sha256_hex(&encrypted_text);
            let text_key =
                layout::packfile_key(&writer_id, PackClass::Text, hlc_max, &text_hash)?;

            for entry in &text_entries {
                object_locations.push(PackObjectLoc {
                    object_kind: pack_object_kind_to_db_kind(entry.kind).to_string(),
                    object_hash: entry.hash.clone(),
                    packfile_key: text_key.clone(),
                    offset: 0,
                    length: text_len,
                    pack_class: PackClass::Text,
                    wire_bytes: entry.raw_bytes,
                });
            }

            packfile_put_items.push((
                text_key,
                encrypted_text,
                PutOptions {
                    content_type: Some("application/octet-stream".to_string()),
                    if_none_match: false,
                    if_match: None,
                    metadata: BTreeMap::new(),
                },
            ));
        }

        // 2. Range-addressable `Mirror` `.hpak`: individually encrypted `.hchk` chunks -> 1 PUT!
        if !mirror_raw_chunks.is_empty() {
            mirror_raw_chunks.sort_by(|a, b| a.0.cmp(&b.0));
            let encrypted_mirror_entries: Vec<PackfileEntryInput> = stream::iter(mirror_raw_chunks)
                .map(|(chunk_hash, chunk_wire)| async move {
                    let raw_len = chunk_wire.len() as u64;
                    let enc = self.encryption.encode_cas_object(&chunk_wire).await?;
                    Ok::<PackfileEntryInput, StorageError>(PackfileEntryInput {
                        kind: PackObjectKind::Chunk,
                        hash: chunk_hash.to_string(),
                        bytes: enc,
                        raw_bytes: raw_len,
                    })
                })
                .buffered(effective_concurrency)
                .try_collect()
                .await?;

            let encoded_mirror = encode_mirror_packfile(&encrypted_mirror_entries)?;
            let mirror_hash = sha256_hex(&encoded_mirror.bytes);
            let mirror_key =
                layout::packfile_key(&writer_id, PackClass::Mirror, hlc_max, &mirror_hash)?;

            for span in &encoded_mirror.spans {
                object_locations.push(PackObjectLoc {
                    object_kind: "chunk".to_string(),
                    object_hash: span.hash.clone(),
                    packfile_key: mirror_key.clone(),
                    offset: span.offset,
                    length: span.length,
                    pack_class: PackClass::Mirror,
                    wire_bytes: u64::from(span.length),
                });
            }

            packfile_put_items.push((
                mirror_key,
                encoded_mirror.bytes,
                PutOptions {
                    content_type: Some("application/octet-stream".to_string()),
                    if_none_match: false,
                    if_match: None,
                    metadata: BTreeMap::new(),
                },
            ));
        }

        let uploaded_receipts = if packfile_put_items.is_empty() {
            Vec::new()
        } else {
            self.store
                .put_many(packfile_put_items, effective_concurrency)
                .await?
        };
        let mut wire_bytes_uploaded: u64 = uploaded_receipts.iter().map(|r| r.bytes_written).sum();

        let segment = HwalSegment::new(&writer_id, events)?
            .with_object_locations(object_locations.clone());
        let raw_wal_json = serialize_hwal_segment(&segment)?;
        let encoded_wal = self
            .encryption
            .encode_document(&raw_wal_json, self.options.wal_zstd_level)
            .await?;

        let seg_uuid = Uuid::now_v7();
        let wal_filename = layout::wal_segment_filename(segment.hlc_max, seg_uuid);
        let wal_key = layout::wal_segment_key(&writer_id, &wal_filename)?;

        let wal_receipt = self
            .store
            .put(
                &wal_key,
                encoded_wal,
                PutOptions {
                    content_type: Some("application/octet-stream".to_string()),
                    if_none_match: false,
                    if_match: None,
                    metadata: BTreeMap::new(),
                },
            )
            .await?;
        wire_bytes_uploaded += wal_receipt.bytes_written;

        // Only record uploaded logical objects as known-live AFTER `.hwal` commits durably.
        if !logical_keys_to_mark.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            known.extend(logical_keys_to_mark);
        }

        let cursor_doc = WriterCursor {
            writer_device_id: writer_id.clone(),
            latest_wal: wal_filename.clone(),
            latest_hlc: segment.hlc_max,
            updated_at: Utc::now().to_rfc3339(),
        };
        let cursor_bytes = serde_json::to_vec(&cursor_doc)?;
        let cursor_key = layout::writer_cursor_key(&writer_id)?;
        let cur_receipt = self
            .store
            .put(
                &cursor_key,
                cursor_bytes,
                PutOptions {
                    content_type: Some("application/json".to_string()),
                    if_none_match: false,
                    if_match: None,
                    metadata: BTreeMap::new(),
                },
            )
            .await?;
        wire_bytes_uploaded += cur_receipt.bytes_written;

        Ok(DetailedPushAck {
            ack: PushAck {
                accepted_event_ids,
                cursor_value: wal_filename,
                server_seq: None,
                deduped_objects,
            },
            wire_bytes_uploaded,
            uploaded_locations: object_locations,
        })
    }

    async fn push_events_loose(
        &self,
        writer_id: String,
        batch: PushBatch,
    ) -> StorageResult<DetailedPushAck> {
        let mut deduped_objects = 0usize;
        let mut upload_tasks: Vec<(String, Vec<u8>)> = Vec::new();
        let mut batch_seen: HashSet<String> = HashSet::new();

        {
            let known = self.known_remote_keys.read().await;
            for (chunk_hash, wire_bytes) in batch.chunks {
                let key = layout::chunk_key(&chunk_hash);
                if known.contains(&key) || !batch_seen.insert(key.clone()) {
                    deduped_objects += 1;
                    continue;
                }
                upload_tasks.push((key, wire_bytes));
            }
            for (pack_hash, wire_bytes) in batch.packs {
                let key = layout::pack_key(&pack_hash);
                if known.contains(&key) || !batch_seen.insert(key.clone()) {
                    deduped_objects += 1;
                    continue;
                }
                upload_tasks.push((key, wire_bytes));
            }
        }

        // Bounded concurrent encoding + batch append-only upload of immutable .hchk and .hpack
        // objects via `ObjectStore::put_many` (0 locks, 0 conditional puts, 0 exists() calls).
        let effective_concurrency = self.effective_upload_concurrency();
        let encoded_items: Vec<(String, Vec<u8>, PutOptions)> = stream::iter(upload_tasks)
            .map(|(key, cas_wire)| async move {
                let encoded = self.encryption.encode_cas_object(&cas_wire).await?;
                let opts = PutOptions {
                    content_type: Some("application/octet-stream".to_string()),
                    if_none_match: false,
                    if_match: None,
                    metadata: BTreeMap::new(),
                };
                Ok::<(String, Vec<u8>, PutOptions), StorageError>((key, encoded, opts))
            })
            .buffer_unordered(effective_concurrency)
            .try_collect()
            .await?;

        let uploaded_receipts = if encoded_items.is_empty() {
            Vec::new()
        } else {
            self.store
                .put_many(encoded_items, effective_concurrency)
                .await?
        };

        let mut wire_bytes_uploaded: u64 = uploaded_receipts.iter().map(|r| r.bytes_written).sum();

        if batch.events.is_empty() {
            if !uploaded_receipts.is_empty() {
                let mut known = self.known_remote_keys.write().await;
                for receipt in uploaded_receipts {
                    known.insert(receipt.key);
                }
            }
            return Ok(DetailedPushAck {
                ack: PushAck {
                    accepted_event_ids: Vec::new(),
                    cursor_value: String::new(),
                    server_seq: None,
                    deduped_objects,
                },
                wire_bytes_uploaded,
                uploaded_locations: Vec::new(),
            });
        }

        let mut events = batch.events;
        events.sort_by(|a, b| a.hlc.cmp(&b.hlc).then_with(|| a.event_id.cmp(&b.event_id)));
        let accepted_event_ids: Vec<Uuid> = events.iter().map(|e| e.event_id).collect();
        let segment = HwalSegment::new(&writer_id, events)?;
        let raw_wal_json = serialize_hwal_segment(&segment)?;
        let encoded_wal = self
            .encryption
            .encode_document(&raw_wal_json, self.options.wal_zstd_level)
            .await?;

        let seg_uuid = Uuid::now_v7();
        let wal_filename = layout::wal_segment_filename(segment.hlc_max, seg_uuid);
        let wal_key = layout::wal_segment_key(&writer_id, &wal_filename)?;

        // Write immutable writer-owned WAL segment (0 locks, 0 conditional puts)
        let wal_receipt = self
            .store
            .put(
                &wal_key,
                encoded_wal,
                PutOptions {
                    content_type: Some("application/octet-stream".to_string()),
                    if_none_match: false,
                    if_match: None,
                    metadata: BTreeMap::new(),
                },
            )
            .await?;
        wire_bytes_uploaded += wal_receipt.bytes_written;

        // Only record uploaded chunks/packs as known-live on the remote AFTER the `.hwal`
        // segment referencing them is durably stored.
        if !uploaded_receipts.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            for receipt in uploaded_receipts {
                known.insert(receipt.key);
            }
        }

        // Update writer's own cursor pointer (`v2/writers/<deviceId>/cursor.json`)
        let cursor_doc = WriterCursor {
            writer_device_id: writer_id.clone(),
            latest_wal: wal_filename.clone(),
            latest_hlc: segment.hlc_max,
            updated_at: Utc::now().to_rfc3339(),
        };
        let cursor_bytes = serde_json::to_vec(&cursor_doc)?;
        let cursor_key = layout::writer_cursor_key(&writer_id)?;
        let cur_receipt = self
            .store
            .put(
                &cursor_key,
                cursor_bytes,
                PutOptions {
                    content_type: Some("application/json".to_string()),
                    if_none_match: false,
                    if_match: None,
                    metadata: BTreeMap::new(),
                },
            )
            .await?;
        wire_bytes_uploaded += cur_receipt.bytes_written;

        Ok(DetailedPushAck {
            ack: PushAck {
                accepted_event_ids,
                cursor_value: wal_filename,
                server_seq: None,
                deduped_objects,
            },
            wire_bytes_uploaded,
            uploaded_locations: Vec::new(),
        })
    }

    async fn decode_and_verify_text_packfile(
        &self,
        packfile_key: &str,
        payload: Option<ObjectPayload>,
    ) -> StorageResult<(Vec<PackfileEntryOutput>, Vec<String>)> {
        let Some(payload) = payload else {
            return Err(StorageError::NotFound {
                key: packfile_key.to_string(),
            });
        };
        let plain_hpak = self.encryption.decode_cas_object(&payload.bytes).await?;
        let entries = decode_text_packfile(&plain_hpak)?;

        let mut verified_keys = Vec::with_capacity(entries.len());
        for entry in &entries {
            let expected = ContentHash::parse(&entry.hash)?;
            match entry.kind {
                PackObjectKind::Pack => {
                    let _ = decode_hpack1(&entry.bytes, Some(&expected))?;
                    verified_keys.push(layout::pack_key(&expected));
                }
                PackObjectKind::TurnBlob | PackObjectKind::Chunk => {
                    let raw = decode_hchk1(&entry.bytes)?;
                    let actual = hash_chunk(&raw);
                    if actual != expected {
                        return Err(StorageError::Core(CoreError::CasCorrupt {
                            expected: expected.to_string(),
                            actual: actual.to_string(),
                        }));
                    }
                    verified_keys.push(layout::chunk_key(&expected));
                }
            }
        }
        Ok((entries, verified_keys))
    }

    /// Downloads, decrypts, unpacks, and cryptographically verifies every `.hpack` & `TurnBlob`
    /// entry inside a solid Zstd [`PackClass::Text`] `HPAK1` packfile in 1 GET.
    pub async fn fetch_text_packfile(
        &self,
        packfile_key: &str,
    ) -> StorageResult<Vec<PackfileEntryOutput>> {
        self.ensure_vault_manifest(false).await?;
        let payload = self.store.get(packfile_key).await?;
        let (entries, verified_keys) = self
            .decode_and_verify_text_packfile(packfile_key, payload)
            .await?;

        if !verified_keys.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            known.extend(verified_keys);
        }
        Ok(entries)
    }

    /// Downloads, decrypts, unpacks, and cryptographically verifies multiple solid Zstd
    /// [`PackClass::Text`] `HPAK1` packfiles in batch via [`ObjectStore::get_many`], streaming
    /// each unpacked packfile directly to `on_packfile` and dropping its in-memory buffers
    /// immediately before decoding the next packfile.
    ///
    /// Returns the total encrypted wire bytes fetched across the requested packfiles.
    pub async fn fetch_and_stream_text_packfiles<F>(
        &self,
        packfile_keys: &[String],
        mut on_packfile: F,
    ) -> StorageResult<u64>
    where
        F: FnMut(String, Vec<PackfileEntryOutput>, u64) -> StorageResult<()>,
    {
        self.ensure_vault_manifest(false).await?;
        if packfile_keys.is_empty() {
            return Ok(0);
        }

        let mut unique_keys: Vec<String> = Vec::with_capacity(packfile_keys.len());
        let mut seen: HashSet<&str> = HashSet::with_capacity(packfile_keys.len());
        for key in packfile_keys {
            if seen.insert(key.as_str()) {
                unique_keys.push(key.clone());
            }
        }

        let mut raw_map = self
            .store
            .get_many(&unique_keys, self.effective_download_concurrency())
            .await?;

        let mut total_wire_bytes = 0u64;
        let mut all_verified_keys = Vec::new();
        for key in unique_keys {
            let payload = raw_map.remove(&key).flatten();
            let wire_bytes = payload.as_ref().map(|p| p.bytes.len() as u64).unwrap_or(0);
            let (entries, verified_keys) =
                self.decode_and_verify_text_packfile(&key, payload).await?;
            all_verified_keys.extend(verified_keys);
            total_wire_bytes = total_wire_bytes.saturating_add(wire_bytes);
            on_packfile(key, entries, wire_bytes)?;
        }

        if !all_verified_keys.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            known.extend(all_verified_keys);
        }
        Ok(total_wire_bytes)
    }

    /// Downloads, decrypts, unpacks, and cryptographically verifies multiple solid Zstd
    /// [`PackClass::Text`] `HPAK1` packfiles in batch via [`ObjectStore::get_many`].
    pub async fn fetch_text_packfiles(
        &self,
        packfile_keys: &[String],
    ) -> StorageResult<Vec<(String, Vec<PackfileEntryOutput>)>> {
        let mut results = Vec::with_capacity(packfile_keys.len());
        self.fetch_and_stream_text_packfiles(packfile_keys, |key, entries, _wire_bytes| {
            results.push((key, entries));
            Ok(())
        })
        .await?;
        Ok(results)
    }

    /// Downloads, decrypts, and verifies multiple legacy loose `.hpack` blobs in batch via
    /// [`ObjectStore::get_many`], streaming each verified blob directly to `on_pack` and dropping
    /// raw buffers immediately. Returns total fetched remote wire bytes.
    pub async fn fetch_and_stream_packs<F>(
        &self,
        pack_hashes: &[String],
        mut on_pack: F,
    ) -> StorageResult<u64>
    where
        F: FnMut(String, Vec<u8>, u64) -> StorageResult<()>,
    {
        self.ensure_vault_manifest(false).await?;
        let mut unique: Vec<(ContentHash, String)> = Vec::with_capacity(pack_hashes.len());
        let mut seen: HashSet<ContentHash> = HashSet::with_capacity(pack_hashes.len());
        for raw in pack_hashes {
            let parsed = ContentHash::parse(raw)?;
            if seen.insert(parsed.clone()) {
                let key = layout::pack_key(&parsed);
                unique.push((parsed, key));
            }
        }
        if unique.is_empty() {
            return Ok(0);
        }

        let keys: Vec<String> = unique.iter().map(|(_, k)| k.clone()).collect();
        let mut raw_map = self
            .store
            .get_many(&keys, self.effective_download_concurrency())
            .await?;

        let mut known_to_add = Vec::with_capacity(unique.len());
        let mut total_wire_bytes = 0u64;
        for (expected, key) in unique {
            let Some(payload) = raw_map.remove(&key).flatten() else {
                return Err(StorageError::NotFound { key });
            };
            let remote_wire_bytes = payload.bytes.len() as u64;
            let plain_wire = self.encryption.decode_cas_object(&payload.bytes).await?;
            drop(payload);
            let _ = decode_hpack1(&plain_wire, Some(&expected))?;
            known_to_add.push(key);
            total_wire_bytes = total_wire_bytes.saturating_add(remote_wire_bytes);
            on_pack(expected.to_string(), plain_wire, remote_wire_bytes)?;
        }

        if !known_to_add.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            known.extend(known_to_add);
        }
        Ok(total_wire_bytes)
    }

    /// Downloads, decrypts, and verifies multiple legacy loose `.hpack` blobs in batch via
    /// [`ObjectStore::get_many`].
    pub async fn fetch_packs(&self, pack_hashes: &[String]) -> StorageResult<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::with_capacity(pack_hashes.len());
        self.fetch_and_stream_packs(pack_hashes, |hash, wire, _remote_bytes| {
            out.push((hash, wire));
            Ok(())
        })
        .await?;
        Ok(out)
    }

    /// Downloads, decrypts, and verifies multiple legacy loose `.hchk` chunks in batch via
    /// [`ObjectStore::get_many`], streaming each verified chunk directly to `on_chunk` and
    /// dropping raw buffers immediately. Returns total fetched remote wire bytes.
    pub async fn fetch_and_stream_chunks<F>(
        &self,
        chunk_hashes: &[String],
        mut on_chunk: F,
    ) -> StorageResult<u64>
    where
        F: FnMut(String, Vec<u8>, u64) -> StorageResult<()>,
    {
        self.ensure_vault_manifest(false).await?;
        let mut unique: Vec<(ContentHash, String)> = Vec::with_capacity(chunk_hashes.len());
        let mut seen: HashSet<ContentHash> = HashSet::with_capacity(chunk_hashes.len());
        for raw in chunk_hashes {
            let parsed = ContentHash::parse(raw)?;
            if seen.insert(parsed.clone()) {
                let key = layout::chunk_key(&parsed);
                unique.push((parsed, key));
            }
        }
        if unique.is_empty() {
            return Ok(0);
        }

        let keys: Vec<String> = unique.iter().map(|(_, k)| k.clone()).collect();
        let mut raw_map = self
            .store
            .get_many(&keys, self.effective_download_concurrency())
            .await?;

        let mut known_to_add = Vec::with_capacity(unique.len());
        let mut total_wire_bytes = 0u64;
        for (expected, key) in unique {
            let Some(payload) = raw_map.remove(&key).flatten() else {
                return Err(StorageError::NotFound { key });
            };
            let remote_wire_bytes = payload.bytes.len() as u64;
            let plain_wire = self.encryption.decode_cas_object(&payload.bytes).await?;
            drop(payload);
            let raw = decode_hchk1(&plain_wire)?;
            let actual = hash_chunk(&raw);
            if actual != expected {
                return Err(StorageError::Core(CoreError::CasCorrupt {
                    expected: expected.to_string(),
                    actual: actual.to_string(),
                }));
            }
            known_to_add.push(key);
            total_wire_bytes = total_wire_bytes.saturating_add(remote_wire_bytes);
            on_chunk(expected.to_string(), plain_wire, remote_wire_bytes)?;
        }

        if !known_to_add.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            known.extend(known_to_add);
        }
        Ok(total_wire_bytes)
    }

    /// Fetches a single `.hchk` chunk from a [`PackClass::Mirror`] `HPAK1` packfile using a
    /// zero-read-amplification [`ObjectStore::get_range`] call, decrypts only that chunk, and
    /// verifies its SHA-256 content hash.
    pub async fn fetch_mirror_chunk_range(
        &self,
        packfile_key: &str,
        offset: u64,
        length: u32,
        expected_hash: &str,
    ) -> StorageResult<Vec<u8>> {
        self.ensure_vault_manifest(false).await?;
        let expected = ContentHash::parse(expected_hash)?;
        let Some(enc_slice) = self
            .store
            .get_range(packfile_key, offset, u64::from(length))
            .await?
        else {
            return Err(StorageError::NotFound {
                key: packfile_key.to_string(),
            });
        };
        let plain_wire = self.encryption.decode_cas_object(&enc_slice).await?;
        let raw = decode_hchk1(&plain_wire)?;
        let actual = hash_chunk(&raw);
        if actual != expected {
            return Err(StorageError::Core(CoreError::CasCorrupt {
                expected: expected.to_string(),
                actual: actual.to_string(),
            }));
        }
        self.known_remote_keys
            .write()
            .await
            .insert(layout::chunk_key(&expected));
        Ok(plain_wire)
    }

    /// Fetches one or more chunks belonging to the same [`PackClass::Mirror`] `HPAK1` packfile
    /// (used in [`crate::HydrationMode::Eager`] to fetch a full mirror packfile in 1 GET when
    /// multiple chunks are needed, or 1 exact Range GET when only a single chunk is needed).
    pub async fn fetch_mirror_packfile_chunks(
        &self,
        packfile_key: &str,
        locs: &[PackObjectLoc],
    ) -> StorageResult<Vec<(String, Vec<u8>)>> {
        if locs.is_empty() {
            return Ok(Vec::new());
        }
        if locs.len() == 1 {
            let loc = &locs[0];
            let wire = self
                .fetch_mirror_chunk_range(
                    packfile_key,
                    loc.offset,
                    loc.length,
                    &loc.object_hash,
                )
                .await?;
            return Ok(vec![(loc.object_hash.clone(), wire)]);
        }

        self.ensure_vault_manifest(false).await?;
        let Some(payload) = self.store.get(packfile_key).await? else {
            return Err(StorageError::NotFound {
                key: packfile_key.to_string(),
            });
        };

        let mut out = Vec::with_capacity(locs.len());
        let mut verified_keys = Vec::with_capacity(locs.len());
        for loc in locs {
            let expected = ContentHash::parse(&loc.object_hash)?;
            let enc_slice =
                extract_mirror_entry_slice(&payload.bytes, loc.offset, loc.length)?;
            let plain_wire = self.encryption.decode_cas_object(&enc_slice).await?;
            let raw = decode_hchk1(&plain_wire)?;
            let actual = hash_chunk(&raw);
            if actual != expected {
                return Err(StorageError::Core(CoreError::CasCorrupt {
                    expected: expected.to_string(),
                    actual: actual.to_string(),
                }));
            }
            verified_keys.push(layout::chunk_key(&expected));
            out.push((loc.object_hash.clone(), plain_wire));
        }

        if !verified_keys.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            known.extend(verified_keys);
        }
        Ok(out)
    }

    /// Batch-fetches chunks across multiple [`PackClass::Mirror`] `HPAK1` packfiles via
    /// [`ObjectStore::get_many`], streaming each verified chunk to `on_chunk` and dropping each
    /// packfile's raw bytes as soon as its chunks are extracted. Returns total wire bytes fetched.
    pub async fn fetch_and_stream_mirror_packfiles_chunks<F>(
        &self,
        groups: &[(String, Vec<PackObjectLoc>)],
        mut on_chunk: F,
    ) -> StorageResult<u64>
    where
        F: FnMut(String, Vec<u8>) -> StorageResult<()>,
    {
        self.ensure_vault_manifest(false).await?;
        // Coalesce duplicate packfile keys while preserving deterministic order so removing a
        // packfile buffer from `raw_map` drops its bytes immediately after all its chunks are read.
        let mut grouped_order: Vec<String> = Vec::with_capacity(groups.len());
        let mut grouped_locs: HashMap<String, Vec<PackObjectLoc>> =
            HashMap::with_capacity(groups.len());
        for (packfile_key, locs) in groups {
            if locs.is_empty() {
                continue;
            }
            if !grouped_locs.contains_key(packfile_key) {
                grouped_order.push(packfile_key.clone());
            }
            grouped_locs
                .entry(packfile_key.clone())
                .or_default()
                .extend(locs.iter().cloned());
        }
        if grouped_order.is_empty() {
            return Ok(0);
        }

        let mut raw_map = self
            .store
            .get_many(&grouped_order, self.effective_download_concurrency())
            .await?;

        let mut verified_keys = Vec::new();
        let mut total_wire_bytes = 0u64;
        for packfile_key in grouped_order {
            let Some(locs) = grouped_locs.remove(&packfile_key) else {
                continue;
            };
            let Some(payload) = raw_map.remove(&packfile_key).flatten() else {
                return Err(StorageError::NotFound { key: packfile_key });
            };
            total_wire_bytes = total_wire_bytes.saturating_add(payload.bytes.len() as u64);
            for loc in locs {
                let expected = ContentHash::parse(&loc.object_hash)?;
                let enc_slice =
                    extract_mirror_entry_slice(&payload.bytes, loc.offset, loc.length)?;
                let plain_wire = self.encryption.decode_cas_object(&enc_slice).await?;
                let raw = decode_hchk1(&plain_wire)?;
                let actual = hash_chunk(&raw);
                if actual != expected {
                    return Err(StorageError::Core(CoreError::CasCorrupt {
                        expected: expected.to_string(),
                        actual: actual.to_string(),
                    }));
                }
                verified_keys.push(layout::chunk_key(&expected));
                on_chunk(loc.object_hash, plain_wire)?;
            }
            // `payload` drops here before moving to the next mirror packfile.
        }

        if !verified_keys.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            known.extend(verified_keys);
        }
        Ok(total_wire_bytes)
    }

    /// Batch-fetches whole [`PackClass::Mirror`] `HPAK1` packfiles via [`ObjectStore::get_many`],
    /// unpacks and SHA-256-verifies all required chunks (strict) plus optional sibling chunks
    /// (best-effort, skipping invalid sibling locators without aborting the requested head), and
    /// invokes `on_packfile` once per packfile after dropping the raw packfile buffer so callers
    /// can persist unpacked chunks incrementally to CAS and SQLite.
    ///
    /// Returns total remote wire bytes fetched across the batch.
    pub async fn fetch_and_stream_mirror_packfiles_with_siblings<F>(
        &self,
        groups: &[MirrorPackfileFetchGroup],
        mut on_packfile: F,
    ) -> StorageResult<u64>
    where
        F: FnMut(String, Vec<(String, Vec<u8>)>, Vec<(String, Vec<u8>)>, u64) -> StorageResult<()>,
    {
        self.ensure_vault_manifest(false).await?;
        let mut grouped_order: Vec<String> = Vec::with_capacity(groups.len());
        let mut grouped_required: HashMap<String, Vec<PackObjectLoc>> =
            HashMap::with_capacity(groups.len());
        let mut grouped_siblings: HashMap<String, Vec<PackObjectLoc>> =
            HashMap::with_capacity(groups.len());
        for g in groups {
            if g.required_locs.is_empty() && g.sibling_locs.is_empty() {
                continue;
            }
            if !grouped_required.contains_key(&g.packfile_key) {
                grouped_order.push(g.packfile_key.clone());
                grouped_required.insert(g.packfile_key.clone(), Vec::new());
                grouped_siblings.insert(g.packfile_key.clone(), Vec::new());
            }
            if let Some(req) = grouped_required.get_mut(&g.packfile_key) {
                req.extend(g.required_locs.iter().cloned());
            }
            if let Some(sib) = grouped_siblings.get_mut(&g.packfile_key) {
                sib.extend(g.sibling_locs.iter().cloned());
            }
        }
        if grouped_order.is_empty() {
            return Ok(0);
        }

        let mut raw_map = self
            .store
            .get_many(&grouped_order, self.effective_download_concurrency())
            .await?;

        let mut verified_keys = Vec::new();
        let mut total_wire_bytes = 0u64;
        for packfile_key in grouped_order {
            let req_locs = grouped_required.remove(&packfile_key).unwrap_or_default();
            let sib_locs = grouped_siblings.remove(&packfile_key).unwrap_or_default();
            let Some(payload) = raw_map.remove(&packfile_key).flatten() else {
                return Err(StorageError::NotFound { key: packfile_key });
            };
            let wire_bytes = payload.bytes.len() as u64;
            total_wire_bytes = total_wire_bytes.saturating_add(wire_bytes);

            let mut seen_hashes: HashSet<String> =
                HashSet::with_capacity(req_locs.len() + sib_locs.len());
            let mut req_out: Vec<(String, Vec<u8>)> = Vec::with_capacity(req_locs.len());
            for loc in req_locs {
                if !seen_hashes.insert(loc.object_hash.clone()) {
                    continue;
                }
                let expected = ContentHash::parse(&loc.object_hash)?;
                let enc_slice =
                    extract_mirror_entry_slice(&payload.bytes, loc.offset, loc.length)?;
                let plain_wire = self.encryption.decode_cas_object(&enc_slice).await?;
                let raw = decode_hchk1(&plain_wire)?;
                let actual = hash_chunk(&raw);
                if actual != expected {
                    return Err(StorageError::Core(CoreError::CasCorrupt {
                        expected: expected.to_string(),
                        actual: actual.to_string(),
                    }));
                }
                verified_keys.push(layout::chunk_key(&expected));
                req_out.push((loc.object_hash, plain_wire));
            }

            let mut sib_out: Vec<(String, Vec<u8>)> = Vec::new();
            for loc in sib_locs {
                if !seen_hashes.insert(loc.object_hash.clone()) {
                    continue;
                }
                let Ok(expected) = ContentHash::parse(&loc.object_hash) else {
                    continue;
                };
                let Ok(enc_slice) =
                    extract_mirror_entry_slice(&payload.bytes, loc.offset, loc.length)
                else {
                    continue;
                };
                let Ok(plain_wire) = self.encryption.decode_cas_object(&enc_slice).await else {
                    continue;
                };
                let Ok(raw) = decode_hchk1(&plain_wire) else {
                    continue;
                };
                if hash_chunk(&raw) != expected {
                    continue;
                }
                verified_keys.push(layout::chunk_key(&expected));
                sib_out.push((loc.object_hash, plain_wire));
            }

            drop(payload);
            on_packfile(packfile_key, req_out, sib_out, wire_bytes)?;
        }

        if !verified_keys.is_empty() {
            let mut known = self.known_remote_keys.write().await;
            known.extend(verified_keys);
        }
        Ok(total_wire_bytes)
    }

    /// Batch-fetches chunks across multiple [`PackClass::Mirror`] `HPAK1` packfiles via
    /// [`ObjectStore::get_many`] (used in [`crate::HydrationMode::Eager`] when multiple chunks per
    /// packfile are requested so full Mirror packfiles are transferred in a single batch call).
    pub async fn fetch_mirror_packfiles_chunks(
        &self,
        groups: &[(String, Vec<PackObjectLoc>)],
    ) -> StorageResult<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::new();
        self.fetch_and_stream_mirror_packfiles_chunks(groups, |hash, wire| {
            out.push((hash, wire));
            Ok(())
        })
        .await?;
        Ok(out)
    }

    async fn load_latest_valid_epoch(&self) -> StorageResult<Option<(ParsedEpochKey, EpochDocument)>> {
        self.load_latest_valid_epoch_if_changed(None).await
    }

    async fn load_latest_valid_epoch_if_changed(
        &self,
        known_epoch_cursor: Option<&str>,
    ) -> StorageResult<Option<(ParsedEpochKey, EpochDocument)>> {
        Ok(self
            .load_latest_valid_epoch_if_changed_with_size(known_epoch_cursor)
            .await?
            .map(|(meta, doc, _size)| (meta, doc)))
    }

    async fn load_latest_valid_epoch_if_changed_with_size(
        &self,
        known_epoch_cursor: Option<&str>,
    ) -> StorageResult<Option<(ParsedEpochKey, EpochDocument, u64)>> {
        let epoch_metas = self.store.list_prefix(EPOCHS_PREFIX).await?;
        let mut parsed_epochs: Vec<ParsedEpochKey> = epoch_metas
            .iter()
            .filter_map(|m| layout::parse_epoch_key(&m.key))
            .collect();
        parsed_epochs.sort_by(|a, b| {
            b.epoch_seq
                .cmp(&a.epoch_seq)
                .then_with(|| b.hlc_max.cmp(&a.hlc_max))
                .then_with(|| b.filename.cmp(&a.filename))
        });

        for ep_meta in parsed_epochs {
            // Avoid downloading the epoch payload when the highest valid candidate already
            // matches the caller's persisted `epoch_cursor`.
            if known_epoch_cursor == Some(ep_meta.filename.as_str()) {
                return Ok(None);
            }
            let key = layout::epoch_key(&ep_meta.filename);
            let Some(payload) = self.store.get(&key).await? else {
                continue;
            };
            let wire_bytes = payload.bytes.len() as u64;
            let decoded = match self.encryption.decode_document(&payload.bytes).await {
                Ok(b) => b,
                Err(err @ StorageError::Auth(_)) => return Err(err),
                Err(_) => continue, // Skip corrupted epoch candidate and try previous valid epoch
            };
            let Ok(doc) = serde_json::from_slice::<EpochDocument>(&decoded) else {
                continue;
            };
            if doc.format != HEPOCH_FORMAT_V1 {
                continue;
            }
            return Ok(Some((ep_meta, doc, wire_bytes)));
        }

        Ok(None)
    }

    async fn decode_wal_payload(
        &self,
        key: &str,
        payload: Option<ObjectPayload>,
    ) -> StorageResult<HwalSegment> {
        let Some(payload) = payload else {
            return Err(StorageError::NotFound {
                key: key.to_string(),
            });
        };
        let raw_json = self.encryption.decode_document(&payload.bytes).await?;
        let seg = deserialize_hwal_segment(&raw_json)?;
        Ok(seg)
    }

    /// Concurrently discovers any newer `.hepoch` baseline (`v2/epochs/`) and all unapplied
    /// per-writer `.hwal` files (`v2/writers/`) without issuing redundant `cursor.json` GETs.
    pub async fn discover_pull_work(&self, cursor: &SyncCursorSet) -> StorageResult<PullDiscovery> {
        self.ensure_vault_manifest(false).await?;

        let (latest_epoch, writer_objects) = tokio::try_join!(
            self.load_latest_valid_epoch_if_changed_with_size(cursor.epoch_cursor.as_deref()),
            self.store.list_prefix(WRITERS_PREFIX),
        )?;

        let mut effective_watermarks = cursor.writer_cursors.clone();
        let mut device_set: HashSet<String> = HashSet::new();

        if let Some((_, ref epoch_doc, _)) = latest_epoch {
            for (writer, wm) in &epoch_doc.writer_watermarks {
                device_set.insert(writer.clone());
                let entry = effective_watermarks
                    .entry(writer.clone())
                    .or_insert_with(|| wm.clone());
                if wm > entry {
                    *entry = wm.clone();
                }
            }
            for ev in &epoch_doc.events {
                let writer_id = epoch_doc
                    .event_writers
                    .get(&ev.event_id)
                    .cloned()
                    .unwrap_or_else(|| infer_writer_from_event(ev));
                device_set.insert(writer_id);
            }
        }

        // Partition discovered `.hwal` segments by writer directly from the `v2/writers/` listing.
        // Checking each writer's highest listed filename against `effective_watermarks` skips idle
        // writers in-memory with zero redundant `cursor.json` network GETs.
        let mut writer_wals: BTreeMap<String, Vec<(ParsedWalKey, u64)>> = BTreeMap::new();
        for meta in &writer_objects {
            if let Some(parsed_wal) = layout::parse_wal_segment_key(&meta.key) {
                writer_wals
                    .entry(parsed_wal.writer_device_id.clone())
                    .or_default()
                    .push((parsed_wal, meta.size_bytes));
            }
        }

        let mut pending_wals: Vec<PendingWalSpec> = Vec::new();
        for (writer_id, mut wals) in writer_wals {
            wals.sort_by(|a, b| a.0.filename.cmp(&b.0.filename));
            let known_wm = effective_watermarks.get(&writer_id);

            let max_listed = wals.last().map(|(w, _)| w.filename.as_str());
            if max_listed.is_none_or(|m| known_wm.is_some_and(|wm| m <= wm.as_str())) {
                continue;
            }

            device_set.insert(writer_id.clone());
            for (wal, size_bytes) in wals {
                if known_wm.is_some_and(|wm| wal.filename.as_str() <= wm.as_str()) {
                    continue;
                }
                let key = layout::wal_segment_key(&writer_id, &wal.filename)?;
                pending_wals.push(PendingWalSpec {
                    writer_device_id: writer_id.clone(),
                    filename: wal.filename,
                    key,
                    hlc_max: wal.hlc_max,
                    size_bytes,
                });
            }
        }

        Ok(PullDiscovery {
            latest_epoch,
            pending_wals,
            remote_devices: device_set.len(),
        })
    }

    /// Batch-fetches and decodes the requested `.hwal` segments via [`ObjectStore::get_many`],
    /// preserving exact input order and returning `(segments, total_wire_bytes)`.
    pub async fn fetch_wal_segments(
        &self,
        specs: &[PendingWalSpec],
    ) -> StorageResult<(Vec<PulledWalSegment>, u64)> {
        self.ensure_vault_manifest(false).await?;
        if specs.is_empty() {
            return Ok((Vec::new(), 0));
        }

        let wal_keys: Vec<String> = specs.iter().map(|s| s.key.clone()).collect();
        let mut raw_wals = self
            .store
            .get_many(&wal_keys, self.effective_download_concurrency())
            .await?;

        let mut out = Vec::with_capacity(specs.len());
        let mut total_wire_bytes = 0u64;
        for spec in specs {
            let payload = raw_wals.remove(&spec.key).flatten();
            let wire_bytes = payload.as_ref().map(|p| p.bytes.len() as u64).unwrap_or(0);
            let segment = self.decode_wal_payload(&spec.key, payload).await?;
            total_wire_bytes = total_wire_bytes.saturating_add(wire_bytes);
            out.push(PulledWalSegment {
                writer_device_id: spec.writer_device_id.clone(),
                filename: spec.filename.clone(),
                wire_bytes,
                segment,
            });
        }

        Ok((out, total_wire_bytes))
    }

    /// Pulls delta events from `.hepoch` baseline (on cold start or whenever a newer valid epoch
    /// supersedes `cursor.epoch_cursor`) and per-writer `.hwal` segments, preserving each event's
    /// originating `writer_device_id`.
    pub async fn pull_events_detailed(
        &self,
        cursor: &SyncCursorSet,
    ) -> StorageResult<DetailedPullBatch> {
        let discovery = self.discover_pull_work(cursor).await?;

        let mut updated_cursors = cursor.clone();
        let mut collected: Vec<PulledEventWithWriter> = Vec::new();
        let mut seen_event_ids: HashSet<Uuid> = HashSet::new();
        let mut loc_map: BTreeMap<(String, String), PackObjectLoc> = BTreeMap::new();

        if let Some((ep_meta, epoch_doc, _wire_bytes)) = discovery.latest_epoch {
            updated_cursors.epoch_cursor = Some(ep_meta.filename);
            for (writer, wm) in epoch_doc.writer_watermarks {
                let entry = updated_cursors
                    .writer_cursors
                    .entry(writer)
                    .or_insert_with(|| wm.clone());
                if wm > *entry {
                    *entry = wm;
                }
            }
            for mut loc in epoch_doc.object_locations {
                let kind = normalize_loc_kind(&loc.object_kind).to_string();
                loc.object_kind = kind.clone();
                loc_map.insert((kind, loc.object_hash.clone()), loc);
            }
            for ev in epoch_doc.events {
                if seen_event_ids.insert(ev.event_id) {
                    let writer_id = epoch_doc
                        .event_writers
                        .get(&ev.event_id)
                        .cloned()
                        .unwrap_or_else(|| infer_writer_from_event(&ev));
                    collected.push(PulledEventWithWriter {
                        writer_device_id: writer_id,
                        event: ev,
                    });
                }
            }
        }

        let (mut fetched_wals, _) = self.fetch_wal_segments(&discovery.pending_wals).await?;

        // Deterministic HLC ordering so newer WAL `object_locations` win cleanly over older ones.
        fetched_wals.sort_by(|a, b| {
            a.segment
                .hlc_max
                .cmp(&b.segment.hlc_max)
                .then_with(|| a.writer_device_id.cmp(&b.writer_device_id))
                .then_with(|| a.filename.cmp(&b.filename))
        });

        for wal in fetched_wals {
            let entry = updated_cursors
                .writer_cursors
                .entry(wal.writer_device_id)
                .or_insert_with(|| wal.filename.clone());
            if wal.filename > *entry {
                *entry = wal.filename;
            }
            for mut loc in wal.segment.object_locations {
                let kind = normalize_loc_kind(&loc.object_kind).to_string();
                loc.object_kind = kind.clone();
                loc_map.insert((kind, loc.object_hash.clone()), loc);
            }
            let seg_writer = wal.segment.writer_device_id;
            for ev in wal.segment.events {
                if seen_event_ids.insert(ev.event_id) {
                    collected.push(PulledEventWithWriter {
                        writer_device_id: seg_writer.clone(),
                        event: ev,
                    });
                }
            }
        }

        collected.sort_by(|a, b| {
            a.event
                .hlc
                .cmp(&b.event.hlc)
                .then_with(|| a.event.event_id.cmp(&b.event.event_id))
        });

        Ok(DetailedPullBatch {
            events: collected,
            object_locations: loc_map.into_values().collect(),
            updated_cursors,
            has_more: false,
        })
    }

    /// Deterministic time-parameterized explicit GC (called by [`SyncCatalog::gc_explicit`] with
    /// `Utc::now()`). Strictly user-triggered; never runs during daily sync!
    pub async fn gc_explicit_at(
        &self,
        opts: GcOptions,
        now: DateTime<Utc>,
    ) -> StorageResult<GcReport> {
        self.ensure_vault_manifest(false).await?;

        let cutoff = now - ChronoDuration::days(i64::from(opts.grace_period_days));
        let latest_epoch = self.load_latest_valid_epoch().await?;
        let epoch_watermarks: BTreeMap<String, String> = latest_epoch
            .as_ref()
            .map(|(_, doc)| doc.writer_watermarks.clone())
            .unwrap_or_default();

        let writer_objects = self.store.list_prefix(WRITERS_PREFIX).await?;
        let mut wals_to_delete: Vec<(String, u64)> = Vec::new();
        // (wal_key, is_superseded_by_latest_epoch)
        let mut surviving_wal_keys: Vec<(String, bool)> = Vec::new();
        let mut skipped_within_grace = 0usize;

        for meta in &writer_objects {
            let Some(parsed_wal) = layout::parse_wal_segment_key(&meta.key) else {
                continue;
            };
            let is_superseded = epoch_watermarks
                .get(&parsed_wal.writer_device_id)
                .is_some_and(|wm| parsed_wal.filename.as_str() <= wm.as_str());

            if is_superseded && opts.prune_old_wals {
                // Only delete if server-side `last_modified` is present, parseable, and older than
                // the safety grace window; conservatively treat missing/unparseable timestamps as
                // within the grace period (matching orphan chunk GC safety).
                let obj_time = parse_object_timestamp(meta);
                if obj_time.is_some_and(|ts| ts <= cutoff) {
                    wals_to_delete.push((meta.key.clone(), meta.size_bytes));
                    continue;
                }
                skipped_within_grace += 1;
            }

            surviving_wal_keys.push((meta.key.clone(), is_superseded));
        }

        let mut chunks_to_delete: Vec<(String, u64)> = Vec::new();
        let mut packfiles_to_delete: Vec<(String, u64)> = Vec::new();
        if opts.prune_orphan_chunks {
            let mut live_chunks: HashSet<ContentHash> = HashSet::new();
            let mut live_packfiles: HashSet<String> = HashSet::new();

            if let Some((_, ref epoch_doc)) = latest_epoch {
                for ev in &epoch_doc.events {
                    if let HwalEventPayload::HeadAdvance {
                        required_chunks,
                        turn_blob_chunks,
                        ..
                    } = &ev.payload
                    {
                        live_chunks.extend(required_chunks.iter().cloned());
                        live_chunks.extend(turn_blob_chunks.iter().cloned());
                    }
                }
                for loc in &epoch_doc.object_locations {
                    live_packfiles.insert(loc.packfile_key.clone());
                }
            }

            let mut surviving_segments: Vec<(bool, HwalSegment)> =
                Vec::with_capacity(surviving_wal_keys.len());
            if !surviving_wal_keys.is_empty() {
                let keys: Vec<String> = surviving_wal_keys.iter().map(|(k, _)| k.clone()).collect();
                let mut raw_wals = self
                    .store
                    .get_many(&keys, self.effective_download_concurrency())
                    .await?;
                for (key, is_superseded) in surviving_wal_keys {
                    let payload = raw_wals.remove(&key).flatten();
                    let seg = self.decode_wal_payload(&key, payload).await?;
                    surviving_segments.push((is_superseded, seg));
                }
            }

            for (is_superseded, seg) in surviving_segments {
                if !is_superseded {
                    for loc in &seg.object_locations {
                        live_packfiles.insert(loc.packfile_key.clone());
                    }
                }
                for ev in seg.events {
                    if let HwalEventPayload::HeadAdvance {
                        required_chunks,
                        turn_blob_chunks,
                        ..
                    } = ev.payload
                    {
                        live_chunks.extend(required_chunks);
                        live_chunks.extend(turn_blob_chunks);
                    }
                }
            }

            let chunk_objects = self.store.list_prefix(CHUNKS_PREFIX).await?;
            for meta in chunk_objects {
                let Some(chunk_hash) = layout::parse_chunk_key(&meta.key) else {
                    continue;
                };
                if live_chunks.contains(&chunk_hash) {
                    continue;
                }
                // Orphan chunk: only delete if strictly older than the safety grace window.
                let obj_time = parse_object_timestamp(&meta);
                if obj_time.is_some_and(|ts| ts <= cutoff) {
                    chunks_to_delete.push((meta.key, meta.size_bytes));
                } else {
                    skipped_within_grace += 1;
                }
            }

            // Plan C Packfile GC: delete unreferenced `.hpak` files past `grace_period_days`
            // (preserving any live L1/Mirror/uncompacted L0 packfile and any within grace or
            // missing `last_modified`).
            let packfile_objects = self.store.list_prefix(PACKFILES_PREFIX).await?;
            for meta in packfile_objects {
                if !meta.key.ends_with(".hpak") {
                    continue;
                }
                if live_packfiles.contains(&meta.key) {
                    continue;
                }
                let obj_time = parse_object_timestamp(&meta);
                if obj_time.is_some_and(|ts| ts <= cutoff) {
                    packfiles_to_delete.push((meta.key, meta.size_bytes));
                } else {
                    skipped_within_grace += 1;
                }
            }
        }

        let wals_deleted = wals_to_delete.len();
        let chunks_deleted = chunks_to_delete.len();
        let packfiles_deleted = packfiles_to_delete.len();
        let bytes_reclaimed: u64 = wals_to_delete
            .iter()
            .chain(chunks_to_delete.iter())
            .chain(packfiles_to_delete.iter())
            .map(|(_, sz)| *sz)
            .sum();

        if !opts.dry_run {
            let all_deletes: Vec<String> = wals_to_delete
                .into_iter()
                .chain(chunks_to_delete)
                .chain(packfiles_to_delete)
                .map(|(k, _)| k)
                .collect();

            stream::iter(all_deletes.clone())
                .map(|key| async move { self.store.delete(&key).await })
                .buffer_unordered(self.effective_upload_concurrency())
                .try_collect::<Vec<()>>()
                .await?;

            let mut known = self.known_remote_keys.write().await;
            for k in all_deletes {
                known.remove(&k);
            }
        }

        Ok(GcReport {
            dry_run: opts.dry_run,
            wals_deleted,
            chunks_deleted,
            packfiles_deleted,
            bytes_reclaimed,
            skipped_within_grace,
        })
    }
}

#[async_trait::async_trait]
impl SyncCatalog for ModeACatalog {
    async fn push_events(&self, batch: PushBatch) -> StorageResult<PushAck> {
        Ok(self.push_events_detailed(batch).await?.ack)
    }

    async fn pull_events(&self, cursor: &SyncCursorSet) -> StorageResult<PullBatch> {
        let detailed = self.pull_events_detailed(cursor).await?;
        Ok(PullBatch {
            events: detailed.events.into_iter().map(|e| e.event).collect(),
            updated_cursors: detailed.updated_cursors,
            has_more: detailed.has_more,
        })
    }

    async fn fetch_pack(&self, pack_hash: &str) -> StorageResult<Vec<u8>> {
        self.ensure_vault_manifest(false).await?;
        let expected = ContentHash::parse(pack_hash)?;
        let key = layout::pack_key(&expected);
        let Some(payload) = self.store.get(&key).await? else {
            return Err(StorageError::NotFound { key });
        };
        let plain_wire = self.encryption.decode_cas_object(&payload.bytes).await?;
        // Verify HPACK1 pack integrity + every record's SHA-256!
        let _ = decode_hpack1(&plain_wire, Some(&expected))?;
        self.known_remote_keys.write().await.insert(key);
        Ok(plain_wire)
    }

    async fn fetch_chunks(&self, chunk_hashes: &[String]) -> StorageResult<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::with_capacity(chunk_hashes.len());
        self.fetch_and_stream_chunks(chunk_hashes, |hash, wire, _remote_bytes| {
            out.push((hash, wire));
            Ok(())
        })
        .await?;
        Ok(out)
    }

    async fn compact_explicit(&self, opts: CompactOptions) -> StorageResult<CompactReport> {
        self.ensure_vault_manifest(false).await?;

        let prev_epoch = self.load_latest_valid_epoch().await?;
        let prev_seq = prev_epoch.as_ref().map(|(m, _)| m.epoch_seq).unwrap_or(0);
        let mut watermarks: BTreeMap<String, String> = prev_epoch
            .as_ref()
            .map(|(_, doc)| doc.writer_watermarks.clone())
            .unwrap_or_default();

        // Collect all uncompacted WAL segments across all writers
        let writer_objects = self.store.list_prefix(WRITERS_PREFIX).await?;
        let mut uncompacted_wals: Vec<ParsedWalKey> = writer_objects
            .iter()
            .filter_map(|m| layout::parse_wal_segment_key(&m.key))
            .filter(|wal| {
                watermarks
                    .get(&wal.writer_device_id)
                    .is_none_or(|wm| wal.filename.as_str() > wm.as_str())
            })
            .collect();
        uncompacted_wals.sort_by(|a, b| {
            a.writer_device_id
                .cmp(&b.writer_device_id)
                .then_with(|| a.filename.cmp(&b.filename))
        });

        let wal_segments_compacted = uncompacted_wals.len();
        if wal_segments_compacted < opts.min_wal_segments {
            return Ok(CompactReport {
                dry_run: opts.dry_run,
                epoch_id: None,
                wal_segments_compacted: 0,
                events_compacted: 0,
                bytes_written: 0,
                packfiles_compacted: 0,
                l1_packfiles_created: 0,
            });
        }

        let mut raw_events: Vec<PulledEventWithWriter> = Vec::new();
        let mut live_loc_map: BTreeMap<(String, String), PackObjectLoc> = BTreeMap::new();
        if let Some((_, prev_doc)) = prev_epoch {
            for mut loc in prev_doc.object_locations {
                let kind = normalize_loc_kind(&loc.object_kind).to_string();
                loc.object_kind = kind.clone();
                live_loc_map.insert((kind, loc.object_hash.clone()), loc);
            }
            for ev in prev_doc.events {
                let writer = prev_doc
                    .event_writers
                    .get(&ev.event_id)
                    .cloned()
                    .unwrap_or_else(|| infer_writer_from_event(&ev));
                raw_events.push(PulledEventWithWriter {
                    writer_device_id: writer,
                    event: ev,
                });
            }
        }

        let mut wal_fetch_specs: Vec<(ParsedWalKey, String)> =
            Vec::with_capacity(uncompacted_wals.len());
        for parsed in uncompacted_wals {
            let key = layout::wal_segment_key(&parsed.writer_device_id, &parsed.filename)?;
            wal_fetch_specs.push((parsed, key));
        }
        let mut fetched_wals: Vec<(ParsedWalKey, HwalSegment)> =
            Vec::with_capacity(wal_fetch_specs.len());
        if !wal_fetch_specs.is_empty() {
            let wal_keys: Vec<String> = wal_fetch_specs.iter().map(|(_, k)| k.clone()).collect();
            let mut raw_wals = self
                .store
                .get_many(&wal_keys, self.effective_download_concurrency())
                .await?;
            for (parsed, key) in wal_fetch_specs {
                let payload = raw_wals.remove(&key).flatten();
                let seg = self.decode_wal_payload(&key, payload).await?;
                fetched_wals.push((parsed, seg));
            }
        }

        fetched_wals.sort_by(|a, b| {
            a.1.hlc_max
                .cmp(&b.1.hlc_max)
                .then_with(|| a.0.writer_device_id.cmp(&b.0.writer_device_id))
                .then_with(|| a.0.filename.cmp(&b.0.filename))
        });

        for (parsed, seg) in fetched_wals {
            let entry = watermarks
                .entry(parsed.writer_device_id.clone())
                .or_insert_with(|| parsed.filename.clone());
            if parsed.filename > *entry {
                *entry = parsed.filename;
            }
            for mut loc in seg.object_locations {
                let kind = normalize_loc_kind(&loc.object_kind).to_string();
                loc.object_kind = kind.clone();
                live_loc_map.insert((kind, loc.object_hash.clone()), loc);
            }
            let writer = seg.writer_device_id;
            for ev in seg.events {
                raw_events.push(PulledEventWithWriter {
                    writer_device_id: writer.clone(),
                    event: ev,
                });
            }
        }

        let compacted = compact_domain_events(raw_events);
        if compacted.is_empty() {
            return Ok(CompactReport {
                dry_run: opts.dry_run,
                epoch_id: None,
                wal_segments_compacted: 0,
                events_compacted: 0,
                bytes_written: 0,
                packfiles_compacted: 0,
                l1_packfiles_created: 0,
            });
        }

        let hlc_max = compacted
            .iter()
            .map(|e| e.event.hlc)
            .max()
            .unwrap_or_else(|| Hlc::zero([0u8; 8]));

        let mut event_writers = BTreeMap::new();
        let mut events = Vec::with_capacity(compacted.len());
        let mut referenced_objects: HashSet<(String, String)> = HashSet::new();
        for item in compacted {
            if let HwalEventPayload::HeadAdvance {
                pack_hash,
                required_chunks,
                turn_blob_chunks,
                ..
            } = &item.event.payload
            {
                referenced_objects.insert(("pack".to_string(), pack_hash.to_string()));
                for ch in required_chunks.iter().chain(turn_blob_chunks.iter()) {
                    referenced_objects.insert(("chunk".to_string(), ch.to_string()));
                }
            }
            event_writers.insert(item.event.event_id, item.writer_device_id);
            events.push(item.event);
        }

        // Retain only packfile locations referenced by compacted live events.
        live_loc_map.retain(|k, _| referenced_objects.contains(k));

        // LSM L0 -> L1 Text Packfile Consolidation:
        // Merge >= 2 small L0 Text `.hpak` files (< 2 MiB) into consolidated 4-8 MiB L1 Text
        // `.hpak` file(s) (`v2/packfiles/l1/text-l1-...`) and rewrite live `object_locations`.
        let mut packfiles_compacted = 0usize;
        let mut l1_packfiles_created = 0usize;
        let mut l1_bytes_written = 0u64;

        let mut text_packfile_keys: BTreeMap<String, u64> = BTreeMap::new();
        for loc in live_loc_map.values() {
            if loc.pack_class == PackClass::Text {
                text_packfile_keys
                    .entry(loc.packfile_key.clone())
                    .or_insert_with(|| u64::from(loc.length));
            }
        }

        if text_packfile_keys.len() >= MIN_L0_PACKFILES_FOR_CONSOLIDATION {
            let remote_packfiles = self.store.list_prefix(PACKFILES_PREFIX).await?;
            let remote_sizes: HashMap<String, u64> = remote_packfiles
                .into_iter()
                .map(|m| (m.key, m.size_bytes))
                .collect();

            let small_l0_keys: Vec<String> = text_packfile_keys
                .into_iter()
                .filter_map(|(pf_key, fallback_len)| {
                    let is_l1 = layout::parse_packfile_key(&pf_key).is_some_and(|p| p.is_l1);
                    if is_l1 {
                        return None;
                    }
                    let size = remote_sizes.get(&pf_key).copied().unwrap_or(fallback_len);
                    (size < L0_TEXT_COMPACT_MAX_BYTES).then_some(pf_key)
                })
                .collect();

            if small_l0_keys.len() >= MIN_L0_PACKFILES_FOR_CONSOLIDATION {
                let small_l0_set: HashSet<String> = small_l0_keys.iter().cloned().collect();
                let downloaded = self.fetch_text_packfiles(&small_l0_keys).await?;

                // Deduplicate live unique entries across all merged L0 Text packfiles.
                let mut merged_unique: BTreeMap<(String, String), PackfileEntryInput> =
                    BTreeMap::new();
                for (_pf_key, entries) in downloaded {
                    for entry in entries {
                        let db_kind = pack_object_kind_to_db_kind(entry.kind).to_string();
                        let lookup = (db_kind.clone(), entry.hash.clone());
                        if !live_loc_map
                            .get(&lookup)
                            .is_some_and(|loc| small_l0_set.contains(&loc.packfile_key))
                        {
                            continue;
                        }
                        merged_unique.entry(lookup).or_insert(PackfileEntryInput {
                            kind: entry.kind,
                            hash: entry.hash,
                            bytes: entry.bytes,
                            raw_bytes: entry.raw_bytes,
                        });
                    }
                }

                if !merged_unique.is_empty() {
                    let mut l1_batches: Vec<Vec<PackfileEntryInput>> = Vec::new();
                    let mut cur_batch: Vec<PackfileEntryInput> = Vec::new();
                    let mut cur_bytes = 0usize;

                    for entry in merged_unique.into_values() {
                        let entry_len = entry.bytes.len();
                        if !cur_batch.is_empty()
                            && cur_bytes.saturating_add(entry_len) > L1_TEXT_TARGET_RAW_BYTES
                        {
                            l1_batches.push(std::mem::take(&mut cur_batch));
                            cur_bytes = 0;
                        }
                        cur_bytes = cur_bytes.saturating_add(entry_len);
                        cur_batch.push(entry);
                    }
                    if !cur_batch.is_empty() {
                        l1_batches.push(cur_batch);
                    }

                    let mut l1_uploads: Vec<(String, Vec<u8>, PutOptions)> = Vec::new();
                    for batch_entries in l1_batches {
                        let encoded_l1 = encode_text_packfile(&batch_entries, opts.zstd_level)?;
                        let encrypted_l1 =
                            self.encryption.encode_cas_object(&encoded_l1.bytes).await?;
                        let l1_len = u32::try_from(encrypted_l1.len()).map_err(|_| {
                            StorageError::Serialization(format!(
                                "consolidated L1 Text packfile size {} exceeds u32::MAX",
                                encrypted_l1.len()
                            ))
                        })?;
                        let l1_hash = sha256_hex(&encrypted_l1);
                        let l1_key =
                            layout::l1_packfile_key(PackClass::Text, hlc_max, &l1_hash)?;

                        for entry in &batch_entries {
                            let db_kind = pack_object_kind_to_db_kind(entry.kind).to_string();
                            live_loc_map.insert(
                                (db_kind.clone(), entry.hash.clone()),
                                PackObjectLoc {
                                    object_kind: db_kind,
                                    object_hash: entry.hash.clone(),
                                    packfile_key: l1_key.clone(),
                                    offset: 0,
                                    length: l1_len,
                                    pack_class: PackClass::Text,
                                    wire_bytes: entry.raw_bytes,
                                },
                            );
                        }

                        l1_bytes_written =
                            l1_bytes_written.saturating_add(encrypted_l1.len() as u64);
                        l1_packfiles_created += 1;
                        if !opts.dry_run {
                            l1_uploads.push((
                                l1_key,
                                encrypted_l1,
                                PutOptions {
                                    content_type: Some("application/octet-stream".to_string()),
                                    if_none_match: false,
                                    if_match: None,
                                    metadata: BTreeMap::new(),
                                },
                            ));
                        }
                    }

                    if !opts.dry_run && !l1_uploads.is_empty() {
                        let concurrency = self.effective_upload_concurrency();
                        self.store.put_many(l1_uploads, concurrency).await?;
                    }
                    packfiles_compacted = small_l0_keys.len();
                }
            }
        }

        let next_seq = prev_seq.saturating_add(1);
        let epoch_doc = EpochDocument {
            format: HEPOCH_FORMAT_V1.to_string(),
            epoch_seq: next_seq,
            hlc_max,
            created_at: Utc::now().to_rfc3339(),
            writer_watermarks: watermarks,
            event_writers,
            events,
            object_locations: live_loc_map.into_values().collect(),
        };

        let raw_json = serde_json::to_vec(&epoch_doc)?;
        let encoded = self
            .encryption
            .encode_document(&raw_json, opts.zstd_level)
            .await?;
        let sha8 = sha256_hex(&encoded)[..8].to_string();
        let filename = layout::epoch_filename(next_seq, hlc_max, &sha8);
        let key = layout::epoch_key(&filename);
        let bytes_written = (encoded.len() as u64).saturating_add(l1_bytes_written);
        let events_compacted = epoch_doc.events.len();

        if !opts.dry_run {
            // Strictly append-only immutable epoch write; NEVER delete WALs or L0 packfiles here (ADR-7).
            self.store
                .put(
                    &key,
                    encoded,
                    PutOptions {
                        content_type: Some("application/octet-stream".to_string()),
                        if_none_match: false,
                        if_match: None,
                        metadata: BTreeMap::new(),
                    },
                )
                .await?;
        }

        Ok(CompactReport {
            dry_run: opts.dry_run,
            epoch_id: Some(filename),
            wal_segments_compacted,
            events_compacted,
            bytes_written,
            packfiles_compacted,
            l1_packfiles_created,
        })
    }

    async fn gc_explicit(&self, opts: GcOptions) -> StorageResult<GcReport> {
        self.gc_explicit_at(opts, Utc::now()).await
    }
}

fn pack_object_kind_to_db_kind(kind: PackObjectKind) -> &'static str {
    match kind {
        PackObjectKind::Pack => "pack",
        PackObjectKind::Chunk | PackObjectKind::TurnBlob => "chunk",
    }
}

pub(crate) fn normalize_loc_kind(kind: &str) -> &str {
    match kind {
        "turn_blob" => "chunk",
        other => other,
    }
}

pub(crate) fn infer_writer_from_event(ev: &HwalEvent) -> String {
    match &ev.payload {
        HwalEventPayload::HeadAdvance { head_id, .. } => head_id
            .parts()
            .map(|(dev, _, _)| dev.to_string())
            .unwrap_or_else(|| "remote".to_string()),
        HwalEventPayload::SessionUpsert {
            origin_device_id, ..
        } => origin_device_id.clone(),
        _ => "remote".to_string(),
    }
}

fn parse_object_timestamp(meta: &ObjectMeta) -> Option<DateTime<Utc>> {
    let raw = meta.last_modified.as_deref()?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return Some(dt.with_timezone(&Utc));
    }
    if let Ok(dt) = DateTime::parse_from_rfc2822(raw) {
        return Some(dt.with_timezone(&Utc));
    }
    None
}

/// Losslessly compacts domain events for an `.hepoch` baseline:
/// - Deduplicates identical `event_id`s
/// - Coalesces `ProjectUpsert` per `project_id` (LWW name + OR-Set harnesses union)
/// - Coalesces `SessionUpsert` per `session_id` (LWW mutable fields)
/// - Coalesces `TagDelta` per `(session_id, tag)` (Add-Wins OR-Set)
/// - Preserves every `HeadAdvance` so all historical `.hpack` turn chains remain intact
fn compact_domain_events(mut input: Vec<PulledEventWithWriter>) -> Vec<PulledEventWithWriter> {
    input.sort_by(|a, b| {
        a.event
            .hlc
            .cmp(&b.event.hlc)
            .then_with(|| a.event.event_id.cmp(&b.event.event_id))
    });

    let mut seen_ids: HashSet<Uuid> = HashSet::with_capacity(input.len());
    let mut projects: HashMap<ProjectId, PulledEventWithWriter> = HashMap::new();
    let mut sessions: HashMap<SessionId, PulledEventWithWriter> = HashMap::new();
    let mut tags: HashMap<(SessionId, String), (Option<PulledEventWithWriter>, Option<PulledEventWithWriter>)> =
        HashMap::new();
    let mut head_advances: Vec<PulledEventWithWriter> = Vec::new();

    for item in input {
        if !seen_ids.insert(item.event.event_id) {
            continue;
        }
        match &item.event.payload {
            HwalEventPayload::ProjectUpsert {
                project_id,
                org_id,
                name,
                project_kind,
                git_root_commit,
                git_remote_url,
                harnesses,
                created_at,
            } => {
                if let Some(existing) = projects.get_mut(project_id) {
                    if let HwalEventPayload::ProjectUpsert {
                        name: ref mut ex_name,
                        project_kind: ref mut ex_kind,
                        git_root_commit: ref mut ex_root,
                        git_remote_url: ref mut ex_remote,
                        harnesses: ref mut ex_harnesses,
                        created_at: ref mut ex_created,
                        ..
                    } = existing.event.payload
                    {
                        if item.event.hlc >= existing.event.hlc {
                            *ex_name = name.clone();
                            existing.event.hlc = item.event.hlc;
                            existing.event.event_id = item.event.event_id;
                            existing.writer_device_id = item.writer_device_id.clone();
                        }
                        if *project_kind == ProjectKind::Git {
                            *ex_kind = ProjectKind::Git;
                        }
                        if ex_root.is_none() {
                            *ex_root = git_root_commit.clone();
                        }
                        if ex_remote.is_none() {
                            *ex_remote = git_remote_url.clone();
                        }
                        if created_at < ex_created {
                            *ex_created = created_at.clone();
                        }
                        let mut union: BTreeSet<HarnessId> = ex_harnesses.iter().copied().collect();
                        union.extend(harnesses.iter().copied());
                        *ex_harnesses = union.into_iter().collect();
                    }
                    let _ = org_id;
                } else {
                    projects.insert(project_id.clone(), item);
                }
            }

            HwalEventPayload::SessionUpsert {
                project_id,
                session_id,
                display_slug,
                title,
                origin_conversation_id,
                visibility,
                archived,
                created_at,
                ..
            } => {
                if let Some(existing) = sessions.get_mut(session_id) {
                    if let HwalEventPayload::SessionUpsert {
                        project_id: ref mut ex_project_id,
                        display_slug: ref mut ex_slug,
                        title: ref mut ex_title,
                        origin_conversation_id: ref mut ex_conv,
                        visibility: ref mut ex_vis,
                        archived: ref mut ex_arch,
                        created_at: ref mut ex_created,
                        ..
                    } = existing.event.payload
                    {
                        if ex_project_id.is_global() && !project_id.is_global() {
                            *ex_project_id = project_id.clone();
                        }
                        if item.event.hlc >= existing.event.hlc {
                            *ex_slug = display_slug.clone();
                            *ex_title = title.clone();
                            *ex_vis = *visibility;
                            *ex_arch = *archived;
                            existing.event.hlc = item.event.hlc;
                            existing.event.event_id = item.event.event_id;
                            existing.writer_device_id = item.writer_device_id.clone();
                        }
                        if ex_conv.is_none() {
                            *ex_conv = origin_conversation_id.clone();
                        }
                        if created_at < ex_created {
                            *ex_created = created_at.clone();
                        }
                    }
                } else {
                    sessions.insert(*session_id, item);
                }
            }

            HwalEventPayload::TagDelta { session_id, tag, op } => {
                let entry = tags.entry((*session_id, tag.clone())).or_insert((None, None));
                match op {
                    TagOp::Add => {
                        if entry
                            .0
                            .as_ref()
                            .is_none_or(|prev| item.event.hlc >= prev.event.hlc)
                        {
                            entry.0 = Some(item);
                        }
                    }
                    TagOp::Remove => {
                        if entry
                            .1
                            .as_ref()
                            .is_none_or(|prev| item.event.hlc >= prev.event.hlc)
                        {
                            entry.1 = Some(item);
                        }
                    }
                }
            }

            HwalEventPayload::HeadAdvance { .. } => {
                head_advances.push(item);
            }
        }
    }

    let mut out = Vec::with_capacity(
        projects.len() + sessions.len() + head_advances.len() + tags.len(),
    );
    out.extend(projects.into_values());
    out.extend(sessions.into_values());
    out.extend(head_advances);
    for (add_opt, rem_opt) in tags.into_values() {
        match (add_opt, rem_opt) {
            (Some(add), Some(rem)) => {
                if add.event.hlc >= rem.event.hlc {
                    out.push(add);
                } else {
                    out.push(rem);
                }
            }
            (Some(add), None) => out.push(add),
            (None, Some(rem)) => out.push(rem),
            (None, None) => {}
        }
    }

    out.sort_by(|a, b| {
        a.event
            .hlc
            .cmp(&b.event.hlc)
            .then_with(|| a.event.event_id.cmp(&b.event.event_id))
    });
    out
}
