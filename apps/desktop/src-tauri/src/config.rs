use crate::error::{IpcError, IpcResult};
use crate::paths::{
    expand_tilde, find_binary_in_path, harness_home_dir, is_executable_file, HumaPaths,
    HUMA_SCHEMA_VERSION,
};
use crate::types::{
    AutoMirrorMode, ConfigPatch, DesktopPrefs, DetectHarnessesResponse, HarnessDetectionItem,
    SetLanguageResponse,
};
use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub const VALID_HARNESSES: &[&str] = &[
    "antigravity",
    "agy-cli",
    "claude-code",
    "claude-desktop",
    "codex",
    "gemini-cli",
    "kimi",
    "zcode",
    "pi",
    "pi-desktop",
    "omp",
    "stepcode",
    "raft",
    "cindy",
    "workbuddy",
    "workbuddy-ai",
    "codebuddy",
    "opencode",
    "cursor",
    "cline",
    "droid",
    "grok",
    "qoder",
    "qoder-cn",
    "dsh",
    "hermes",
    "devin",
    "minimax-code",
    "dim",
    "liveagent",
    "alma",
    "openmausbot",
    "catpaw",
    "t3code",
    "manual",
];

pub fn now_iso_string() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Atomically writes `bytes` to `path` using a unique temporary file in the same directory,
/// applying Unix file mode BEFORE writing data, syncing to disk, and atomically renaming.
/// Refuses to write through an existing symlink at `path`.
pub fn write_bytes_atomic(path: &Path, bytes: &[u8], unix_mode: u32) -> IpcResult<()> {
    #[cfg(not(unix))]
    let _ = unix_mode;

    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return Err(IpcError::new(
                "UNSAFE_PATH",
                format!("Refusing to overwrite symlink at {}", path.display()),
            ));
        }
    }

    let parent = path.parent().ok_or_else(|| {
        IpcError::invalid_input(format!("Path has no parent directory: {}", path.display()))
    })?;
    fs::create_dir_all(parent)
        .map_err(|e| IpcError::io(format!("Failed to create directory {}", parent.display()), e))?;

    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let tmp_name = format!(
        ".{file_name}.tmp.{}.{}",
        std::process::id(),
        Uuid::new_v4().simple()
    );
    let tmp_path = parent.join(tmp_name);

    let write_result = (|| -> std::io::Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(unix_mode);
        }
        let mut file = opts.open(&tmp_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(unix_mode))?;
        }
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_result {
        let _ = fs::remove_file(&tmp_path);
        return Err(IpcError::io(
            format!("Failed to write temporary file {}", tmp_path.display()),
            err,
        ));
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(IpcError::io(
            format!("Failed to atomically replace {}", path.display()),
            err,
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(unix_mode));
    }

    Ok(())
}

pub fn write_json_atomic(path: &Path, value: &Value, unix_mode: u32) -> IpcResult<()> {
    let mut rendered = serde_json::to_string_pretty(value)?;
    rendered.push('\n');
    write_bytes_atomic(path, rendered.as_bytes(), unix_mode)
}

pub fn read_json_object(path: &Path) -> IpcResult<Map<String, Value>> {
    let raw = fs::read_to_string(path)
        .map_err(|e| IpcError::io(format!("Failed to read {}", path.display()), e))?;
    let val: Value = serde_json::from_str(&raw)?;
    val.as_object().cloned().ok_or_else(|| {
        IpcError::new(
            "PARSE_ERROR",
            format!("Expected JSON object in {}", path.display()),
        )
    })
}

// ---------------------------------------------------------------------------
// Config (~/.huma/config.json) — preserves ALL unknown fields
// ---------------------------------------------------------------------------

pub const DEFAULT_RESOURCE_PROFILE: &str = "balanced";

pub fn validate_resource_profile(raw: &str) -> IpcResult<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "eco" => Ok("eco"),
        "balanced" => Ok("balanced"),
        "fast" => Ok("fast"),
        other => Err(IpcError::invalid_input(format!(
            "Unsupported resourceProfile \"{other}\". Expected \"eco\", \"balanced\", or \"fast\"."
        ))),
    }
}

pub fn read_resource_profile(paths: &HumaPaths) -> &'static str {
    if !paths.config_path.is_file() {
        return DEFAULT_RESOURCE_PROFILE;
    }
    read_json_object(&paths.config_path)
        .ok()
        .and_then(|root| {
            root.get("resourceProfile")
                .and_then(Value::as_str)
                .and_then(|s| validate_resource_profile(s).ok())
        })
        .unwrap_or(DEFAULT_RESOURCE_PROFILE)
}

pub fn load_config(paths: &HumaPaths) -> IpcResult<Value> {
    if !paths.config_path.is_file() {
        return Err(IpcError::not_initialized(&paths.home.to_string_lossy()));
    }
    let mut map = read_json_object(&paths.config_path)?;
    let prefs = load_desktop_prefs(paths);
    map.insert("closeToTray".to_string(), Value::Bool(prefs.close_to_tray));
    Ok(Value::Object(map))
}

pub fn update_config(paths: &HumaPaths, patch: &ConfigPatch) -> IpcResult<Value> {
    // Update desktop-only preferences even if Huma isn't initialized yet
    let mut prefs = load_desktop_prefs(paths);
    let touches_desktop_prefs =
        patch.close_to_tray.is_some() || patch.daemon_user_stopped.is_some();
    if touches_desktop_prefs {
        if let Some(close_to_tray) = patch.close_to_tray {
            prefs.close_to_tray = close_to_tray;
        }
        if let Some(stopped) = patch.daemon_user_stopped {
            prefs.daemon_user_stopped = stopped;
        }
        save_desktop_prefs(paths, &prefs)?;
    }

    let touches_core_config = patch.device_name.is_some()
        || patch.default_branch.is_some()
        || patch.auto_sync.is_some()
        || patch.default_remote.is_some()
        || patch.update.is_some()
        || patch.idle_seconds.is_some()
        || patch.interval_seconds.is_some()
        || patch.resource_profile.is_some();

    if !paths.config_path.is_file() {
        if touches_desktop_prefs && !touches_core_config {
            return Ok(json!({
                "closeToTray": prefs.close_to_tray,
            }));
        }
        return Err(IpcError::not_initialized(&paths.home.to_string_lossy()));
    }

    let mut root = read_json_object(&paths.config_path)?;

    if let Some(device_name) = &patch.device_name {
        let trimmed = device_name.trim();
        if trimmed.is_empty() {
            return Err(IpcError::invalid_input("deviceName cannot be empty"));
        }
        root.insert("deviceName".to_string(), Value::String(trimmed.to_string()));
    }

    if let Some(default_branch) = &patch.default_branch {
        let trimmed = default_branch.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return Err(IpcError::invalid_input("Invalid defaultBranch"));
        }
        root.insert(
            "defaultBranch".to_string(),
            Value::String(trimmed.to_string()),
        );
    }

    if let Some(auto_sync) = patch.auto_sync {
        root.insert("autoSync".to_string(), Value::Bool(auto_sync));
    }

    if let Some(idle_seconds) = patch.idle_seconds {
        root.insert("idleSeconds".to_string(), json!(idle_seconds));
    }

    if let Some(interval_seconds) = patch.interval_seconds {
        if interval_seconds == 0 {
            return Err(IpcError::invalid_input("intervalSeconds must be greater than 0"));
        }
        root.insert("intervalSeconds".to_string(), json!(interval_seconds));
    }

    if let Some(profile_raw) = &patch.resource_profile {
        let normalized = validate_resource_profile(profile_raw)?;
        root.insert(
            "resourceProfile".to_string(),
            Value::String(normalized.to_string()),
        );
    }

    if let Some(default_remote_opt) = &patch.default_remote {
        match default_remote_opt {
            Some(remote_name) => {
                let trimmed = remote_name.trim();
                if trimmed.is_empty() {
                    root.insert("defaultRemote".to_string(), Value::Null);
                } else {
                    let valid = crate::paths::validate_remote_name(trimmed)?;
                    root.insert("defaultRemote".to_string(), Value::String(valid));
                }
            }
            None => {
                root.insert("defaultRemote".to_string(), Value::Null);
            }
        }
    }

    if let Some(update_patch) = &patch.update {
        if let Some(patch_obj) = update_patch.as_object() {
            let mut merged_update = root
                .get("update")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            for (k, v) in patch_obj {
                merged_update.insert(k.clone(), v.clone());
            }
            root.insert("update".to_string(), Value::Object(merged_update));
        }
    }

    if touches_core_config {
        root.remove("closeToTray");
        root.insert("updatedAt".to_string(), Value::String(now_iso_string()));
        let disk_value = Value::Object(root.clone());
        write_json_atomic(&paths.config_path, &disk_value, 0o644)?;
    }

    root.insert("closeToTray".to_string(), Value::Bool(prefs.close_to_tray));
    Ok(Value::Object(root))
}

pub fn set_harness_enabled(paths: &HumaPaths, harness: &str, enabled: bool) -> IpcResult<Value> {
    if !VALID_HARNESSES.contains(&harness) {
        return Err(IpcError::invalid_input(format!(
            "Unsupported harness \"{harness}\""
        )));
    }
    if !paths.config_path.is_file() {
        return Err(IpcError::not_initialized(&paths.home.to_string_lossy()));
    }

    let mut root = read_json_object(&paths.config_path)?;
    let mut harnesses = root
        .get("harnesses")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let mut entry = harnesses
        .get(harness)
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_else(|| {
            let mut m = Map::new();
            m.insert("detected".to_string(), Value::Bool(false));
            m.insert("dataDir".to_string(), Value::Null);
            m
        });

    entry.insert("enabled".to_string(), Value::Bool(enabled));
    harnesses.insert(harness.to_string(), Value::Object(entry));
    root.insert("harnesses".to_string(), Value::Object(harnesses));
    root.insert("updatedAt".to_string(), Value::String(now_iso_string()));

    let disk_value = Value::Object(root.clone());
    write_json_atomic(&paths.config_path, &disk_value, 0o644)?;

    let prefs = load_desktop_prefs(paths);
    root.insert("closeToTray".to_string(), Value::Bool(prefs.close_to_tray));
    Ok(Value::Object(root))
}

/// Returns `true` for harnesses whose Rust adapter synthesizes native local session files
/// directly from universal text turns under `RestoreMode::Native` (supporting cross-agent
/// auto-mirroring in addition to cross-device same-harness restore).
///
/// Verified against every adapter in `crates/huma-adapters/src/tier1/` & `tier2/`:
/// - `antigravity` & `agy-cli` require native `.db`/`.pb` mirror artifacts (`false`).
/// - Handoff-only adapters (`claude-desktop`, `raft`, `cindy`, `cline`, `devin`, `droid`,
///   `dsh`, `grok`, `hermes`, `minimax-code`, `dim`, `alma`, `openmausbot`, `catpaw`,
///   `liveagent`, `t3code`, `manual`) do not write native stores (`false`).
pub fn supports_cross_agent_mirror(harness: &str) -> bool {
    matches!(
        harness,
        "claude-code"
            | "codex"
            | "gemini-cli"
            | "kimi"
            | "opencode"
            | "pi"
            | "pi-desktop"
            | "cursor"
            | "qoder"
            | "qoder-cn"
            | "omp"
            | "stepcode"
            | "workbuddy"
            | "workbuddy-ai"
            | "codebuddy"
            | "zcode"
    )
}

/// Returns `true` if `harness` supports non-handoff `RestoreMode::Native` auto-mirroring
/// (either via cross-agent text-to-native synthesis OR same-family binary mirror restore).
pub fn supports_native_auto_mirror(harness: &str) -> bool {
    supports_cross_agent_mirror(harness) || requires_native_binary_mirror(harness)
}

/// Returns `true` for harnesses whose `RestoreMode::Native` requires same-family binary
/// mirror artifacts (`.db`/`.pb`), specifically `antigravity` and `agy-cli`.
pub fn requires_native_binary_mirror(harness: &str) -> bool {
    matches!(harness, "antigravity" | "agy-cli")
}

/// Returns the compatible same-family source harness slugs for `harness`.
///
/// - `"antigravity"` (Desktop) accepts both Desktop `"antigravity"` and CLI `"agy-cli"`
///   conversations natively into `~/.gemini/antigravity/`.
/// - `"agy-cli"` accepts ONLY `"agy-cli"` — never mirror Desktop `"antigravity"` sessions into
///   `~/.gemini/antigravity-cli/conversations/`, because Antigravity Desktop 2.38.0's
///   `language_server` watches `antigravity-cli/conversations/` and clobbers matching Desktop
///   rows with `default-cli-project`, `title=""`, and `CORTEX_TRAJECTORY_SOURCE_CLI`.
pub fn compatible_same_harnesses(harness: &str) -> &'static [&'static str] {
    match harness {
        "antigravity" => &["antigravity", "agy-cli"],
        "agy-cli" => &["agy-cli"],
        "claude-code" => &["claude-code"],
        "claude-desktop" => &["claude-desktop"],
        "codex" => &["codex"],
        "gemini-cli" => &["gemini-cli"],
        "kimi" => &["kimi"],
        "zcode" => &["zcode"],
        "pi" => &["pi"],
        "pi-desktop" => &["pi-desktop"],
        "omp" => &["omp"],
        "stepcode" => &["stepcode"],
        "raft" => &["raft"],
        "cindy" => &["cindy"],
        "workbuddy" => &["workbuddy"],
        "workbuddy-ai" => &["workbuddy-ai"],
        "codebuddy" => &["codebuddy"],
        "opencode" => &["opencode"],
        "cursor" => &["cursor"],
        "cline" => &["cline"],
        "droid" => &["droid"],
        "grok" => &["grok"],
        "qoder" => &["qoder"],
        "qoder-cn" => &["qoder-cn"],
        "dsh" => &["dsh"],
        "hermes" => &["hermes"],
        "devin" => &["devin"],
        "minimax-code" => &["minimax-code"],
        "dim" => &["dim"],
        "liveagent" => &["liveagent"],
        "alma" => &["alma"],
        "openmausbot" => &["openmausbot"],
        "catpaw" => &["catpaw"],
        "t3code" => &["t3code"],
        "manual" => &["manual"],
        _ => &[],
    }
}

/// Clamps a requested [`AutoMirrorMode`] to what `harness` natively supports:
/// - Handoff-only harnesses (`!supports_native_auto_mirror`) always clamp to [`AutoMirrorMode::Off`].
/// - Binary same-family harnesses (`antigravity`, `agy-cli`) clamp [`AutoMirrorMode::CrossAgent`]
///   down to [`AutoMirrorMode::SameHarness`].
/// - Text-native harnesses (`supports_cross_agent_mirror`) allow all three modes.
pub fn clamp_auto_mirror_mode(harness: &str, mode: AutoMirrorMode) -> AutoMirrorMode {
    if !supports_native_auto_mirror(harness) {
        return AutoMirrorMode::Off;
    }
    match mode {
        AutoMirrorMode::Off => AutoMirrorMode::Off,
        AutoMirrorMode::SameHarness => AutoMirrorMode::SameHarness,
        AutoMirrorMode::CrossAgent => {
            if supports_cross_agent_mirror(harness) {
                AutoMirrorMode::CrossAgent
            } else {
                AutoMirrorMode::SameHarness
            }
        }
    }
}

/// Backward-compatible resolution of a harness's [`AutoMirrorMode`] from its optional
/// `config.json` `harnesses.<slug>` entry:
/// 1. If `!supports_native_auto_mirror(slug)` -> always [`AutoMirrorMode::Off`].
/// 2. Else if `autoMirrorMode` is set (`"off" | "same-harness" | "cross-agent"`) -> parse & clamp.
/// 3. Else if legacy boolean `autoMirror` is set:
///    - `true` -> `CrossAgent` if `supports_cross_agent_mirror(slug)` else `SameHarness`
///    - `false` -> `Off` (preserves explicit user opt-out)
/// 4. Else (neither key present, or harness not yet in `config.json`) -> default
///    [`AutoMirrorMode::Off`] (backup-only until the user explicitly opts in).
pub fn resolve_harness_auto_mirror_mode(slug: &str, entry: Option<&Value>) -> AutoMirrorMode {
    if !supports_native_auto_mirror(slug) {
        return AutoMirrorMode::Off;
    }
    if let Some(parsed) = entry
        .and_then(|v| v.get("autoMirrorMode"))
        .and_then(Value::as_str)
        .and_then(AutoMirrorMode::parse_str)
    {
        return clamp_auto_mirror_mode(slug, parsed);
    }
    if let Some(legacy_bool) = entry
        .and_then(|v| v.get("autoMirror"))
        .and_then(Value::as_bool)
    {
        return if legacy_bool {
            if supports_cross_agent_mirror(slug) {
                AutoMirrorMode::CrossAgent
            } else {
                AutoMirrorMode::SameHarness
            }
        } else {
            AutoMirrorMode::Off
        };
    }
    AutoMirrorMode::Off
}

/// Persists `harnesses.<slug>.autoMirrorMode` AND keeps legacy `harnesses.<slug>.autoMirror`
/// (`mode != Off`) in sync atomically while preserving all unknown top-level and per-harness keys.
///
/// Requests for `"cross-agent"` on non-cross-agent harnesses safely clamp to `"same-harness"`
/// (and any non-`Off` mode on handoff-only harnesses clamps to `"off"`).
pub fn set_harness_auto_mirror_mode(
    paths: &HumaPaths,
    harness: &str,
    mode: AutoMirrorMode,
) -> IpcResult<Value> {
    if !VALID_HARNESSES.contains(&harness) {
        return Err(IpcError::invalid_input(format!(
            "Unsupported harness \"{harness}\""
        )));
    }
    if !paths.config_path.is_file() {
        return Err(IpcError::not_initialized(&paths.home.to_string_lossy()));
    }

    let effective_mode = clamp_auto_mirror_mode(harness, mode);

    let mut root = read_json_object(&paths.config_path)?;
    let mut harnesses = root
        .get("harnesses")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let mut entry = harnesses
        .get(harness)
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_else(|| {
            let mut m = Map::new();
            m.insert("detected".to_string(), Value::Bool(false));
            m.insert("enabled".to_string(), Value::Bool(true));
            m.insert("dataDir".to_string(), Value::Null);
            m
        });

    entry.insert(
        "autoMirrorMode".to_string(),
        Value::String(effective_mode.as_str().to_string()),
    );
    entry.insert(
        "autoMirror".to_string(),
        Value::Bool(effective_mode.is_enabled()),
    );
    harnesses.insert(harness.to_string(), Value::Object(entry));
    root.insert("harnesses".to_string(), Value::Object(harnesses));
    root.insert("updatedAt".to_string(), Value::String(now_iso_string()));

    let disk_value = Value::Object(root.clone());
    write_json_atomic(&paths.config_path, &disk_value, 0o644)?;

    let prefs = load_desktop_prefs(paths);
    root.insert("closeToTray".to_string(), Value::Bool(prefs.close_to_tray));
    Ok(Value::Object(root))
}

/// Backward-compatible boolean wrapper around [`set_harness_auto_mirror_mode`]:
/// - `true` -> `CrossAgent` (if cross-agent supported) else `SameHarness` (clamped to `Off` for
///   handoff-only harnesses).
/// - `false` -> `Off`.
pub fn set_harness_auto_mirror(
    paths: &HumaPaths,
    harness: &str,
    auto_mirror: bool,
) -> IpcResult<Value> {
    let mode = if auto_mirror {
        if supports_cross_agent_mirror(harness) {
            AutoMirrorMode::CrossAgent
        } else {
            AutoMirrorMode::SameHarness
        }
    } else {
        AutoMirrorMode::Off
    };
    set_harness_auto_mirror_mode(paths, harness, mode)
}

/// Reads the effective [`AutoMirrorMode`] for a single harness from `config.json`.
/// Returns [`AutoMirrorMode::Off`] when Huma is uninitialized or `enabled == false`.
pub fn get_harness_auto_mirror_mode(paths: &HumaPaths, slug: &str) -> AutoMirrorMode {
    if !paths.config_path.is_file() || !supports_native_auto_mirror(slug) {
        return AutoMirrorMode::Off;
    }
    let config_harnesses: Map<String, Value> = read_json_object(&paths.config_path)
        .ok()
        .and_then(|root| root.get("harnesses").and_then(Value::as_object).cloned())
        .unwrap_or_default();
    let entry = config_harnesses.get(slug);
    let enabled = entry
        .and_then(|v| v.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if !enabled {
        return AutoMirrorMode::Off;
    }
    resolve_harness_auto_mirror_mode(slug, entry)
}

/// Returns the sorted list of `(harness_slug, effective_mode)` pairs for every native-capable
/// harness with `enabled != false` and resolved [`AutoMirrorMode`] != `Off`.
///
/// Harnesses not yet present in `config.json.harnesses` default to `enabled = true` and
/// [`AutoMirrorMode::SameHarness`] (matching `detect_harnesses`); actual disk mirroring in
/// `V2Engine` additionally verifies `adapter.detect(&env)` before touching any local directory.
pub fn list_auto_mirror_harness_modes(paths: &HumaPaths) -> Vec<(String, AutoMirrorMode)> {
    if !paths.config_path.is_file() {
        return Vec::new();
    }
    let config_harnesses: Map<String, Value> = read_json_object(&paths.config_path)
        .ok()
        .and_then(|root| root.get("harnesses").and_then(Value::as_object).cloned())
        .unwrap_or_default();

    let mut out = Vec::new();
    for &slug in VALID_HARNESSES {
        if !supports_native_auto_mirror(slug) {
            continue;
        }
        let entry = config_harnesses.get(slug);
        let enabled = entry
            .and_then(|v| v.get("enabled"))
            .and_then(Value::as_bool)
            .unwrap_or(true);
        if !enabled {
            continue;
        }
        let mode = resolve_harness_auto_mirror_mode(slug, entry);
        if mode.is_enabled() {
            out.push((slug.to_string(), mode));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Returns the sorted list of harness slugs that have `enabled != false` AND effective
/// [`AutoMirrorMode`] != `Off`.
pub fn list_auto_mirror_enabled_harnesses(paths: &HumaPaths) -> Vec<String> {
    list_auto_mirror_harness_modes(paths)
        .into_iter()
        .map(|(slug, _)| slug)
        .collect()
}

/// Atomically applies multiple harness `enabled` overrides into `config.json`.
/// Used during onboarding strictly BEFORE spawning the background daemon so unchecked
/// harnesses are never scanned or ingested on the first tick.
pub fn apply_harness_overrides(
    paths: &HumaPaths,
    overrides: &HashMap<String, bool>,
) -> IpcResult<Value> {
    if !paths.config_path.is_file() {
        return Err(IpcError::not_initialized(&paths.home.to_string_lossy()));
    }
    if overrides.is_empty() {
        return load_config(paths);
    }

    let mut root = read_json_object(&paths.config_path)?;
    let mut harnesses = root
        .get("harnesses")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    for (harness, enabled) in overrides {
        if !VALID_HARNESSES.contains(&harness.as_str()) {
            return Err(IpcError::invalid_input(format!(
                "Unsupported harness \"{harness}\""
            )));
        }
        let mut entry = harnesses
            .get(harness)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_else(|| {
                let mut m = Map::new();
                m.insert("detected".to_string(), Value::Bool(false));
                m.insert("dataDir".to_string(), Value::Null);
                m
            });
        entry.insert("enabled".to_string(), Value::Bool(*enabled));
        harnesses.insert(harness.clone(), Value::Object(entry));
    }

    root.insert("harnesses".to_string(), Value::Object(harnesses));
    root.insert("updatedAt".to_string(), Value::String(now_iso_string()));

    let disk_value = Value::Object(root.clone());
    write_json_atomic(&paths.config_path, &disk_value, 0o644)?;

    let prefs = load_desktop_prefs(paths);
    root.insert("closeToTray".to_string(), Value::Bool(prefs.close_to_tray));
    Ok(Value::Object(root))
}

// ---------------------------------------------------------------------------
// Desktop Preferences (~/.huma/desktop-prefs.json)
// ---------------------------------------------------------------------------

pub fn load_desktop_prefs(paths: &HumaPaths) -> DesktopPrefs {
    let Ok(raw) = fs::read_to_string(&paths.desktop_prefs_path) else {
        return DesktopPrefs::default();
    };
    serde_json::from_str(&raw).unwrap_or_default()
}

pub fn save_desktop_prefs(paths: &HumaPaths, prefs: &DesktopPrefs) -> IpcResult<()> {
    let val = serde_json::to_value(prefs)?;
    write_json_atomic(&paths.desktop_prefs_path, &val, 0o644)
}

/// Persists onboarding completion and the user's explicit background-daemon opt-in choice
/// atomically into `desktop-prefs.json`, preserving all other desktop preferences.
pub fn persist_onboarding_completed(
    paths: &HumaPaths,
    start_daemon: bool,
) -> IpcResult<DesktopPrefs> {
    let mut prefs = load_desktop_prefs(paths);
    prefs.onboarding_completed = true;
    prefs.daemon_user_stopped = !start_daemon;
    save_desktop_prefs(paths, &prefs)?;
    Ok(prefs)
}

/// Resets `onboarding_completed` back to `false` so the user can re-open the onboarding
/// guide from Settings without disturbing other saved desktop preferences.
pub fn persist_onboarding_reset(paths: &HumaPaths) -> IpcResult<DesktopPrefs> {
    let mut prefs = load_desktop_prefs(paths);
    prefs.onboarding_completed = false;
    save_desktop_prefs(paths, &prefs)?;
    Ok(prefs)
}

// ---------------------------------------------------------------------------
// Language / Locale
// ---------------------------------------------------------------------------

pub fn normalize_locale(raw: &str) -> Option<&'static str> {
    let lower = raw.trim().to_ascii_lowercase().replace('_', "-");
    if lower == "en" || lower.starts_with("en-") {
        Some("en")
    } else if lower == "zh" || lower.starts_with("zh-") {
        Some("zh-CN")
    } else {
        None
    }
}

pub fn detect_system_locale() -> &'static str {
    for var in ["HUMA_LANG", "LC_ALL", "LC_MESSAGES", "LANG"] {
        if let Ok(val) = std::env::var(var) {
            if let Some(norm) = normalize_locale(&val) {
                return norm;
            }
        }
    }
    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = std::process::Command::new("defaults")
            .args(["read", "-g", "AppleLanguages"])
            .output()
        {
            if out.status.success() {
                let text = String::from_utf8_lossy(&out.stdout);
                for line in text.lines() {
                    let cleaned = line.trim().trim_matches(|c| c == '"' || c == ',' || c == '(' || c == ')');
                    if let Some(norm) = normalize_locale(cleaned) {
                        return norm;
                    }
                }
            }
        }
    }
    "en"
}

pub fn read_saved_language(paths: &HumaPaths) -> Option<String> {
    if paths.config_path.is_file() {
        if let Ok(root) = read_json_object(&paths.config_path) {
            if let Some(lang) = root.get("language").and_then(Value::as_str) {
                if let Some(norm) = normalize_locale(lang) {
                    return Some(norm.to_string());
                }
            }
            return None;
        }
    }
    load_desktop_prefs(paths)
        .language_fallback
        .and_then(|s| normalize_locale(&s).map(str::to_string))
}

pub fn resolve_effective_locale(paths: &HumaPaths) -> (String, Option<String>) {
    let saved = read_saved_language(paths);
    if let Ok(env_lang) = std::env::var("HUMA_LANG") {
        if let Some(norm) = normalize_locale(&env_lang) {
            return (norm.to_string(), saved);
        }
    }
    if let Some(ref lang) = saved {
        return (lang.clone(), saved);
    }
    (detect_system_locale().to_string(), None)
}

pub fn set_language(paths: &HumaPaths, locale_arg: &str) -> IpcResult<SetLanguageResponse> {
    let trimmed = locale_arg.trim();
    let is_auto = matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "auto" | "reset" | "unset" | "default"
    );

    let saved_language: Option<String> = if is_auto {
        None
    } else {
        let norm = normalize_locale(trimmed).ok_or_else(|| {
            IpcError::invalid_input(format!(
                "Unsupported language \"{locale_arg}\". Supported values: en, zh-CN, auto."
            ))
        })?;
        Some(norm.to_string())
    };

    if paths.config_path.is_file() {
        let mut root = read_json_object(&paths.config_path)?;
        match &saved_language {
            Some(lang) => {
                root.insert("language".to_string(), Value::String(lang.clone()));
            }
            None => {
                root.remove("language");
            }
        }
        root.insert("updatedAt".to_string(), Value::String(now_iso_string()));
        write_json_atomic(&paths.config_path, &Value::Object(root), 0o644)?;
    }

    // Mirror into desktop prefs so pre-init language selection persists too
    let mut prefs = load_desktop_prefs(paths);
    prefs.language_fallback = saved_language.clone();
    let _ = save_desktop_prefs(paths, &prefs);

    let effective = saved_language
        .clone()
        .unwrap_or_else(|| detect_system_locale().to_string());

    Ok(SetLanguageResponse {
        locale: effective,
        saved_language,
    })
}

// ---------------------------------------------------------------------------
// Credentials (~/.huma/credentials.json) — strict 0600 atomic persistence
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum StoredRemoteCredential {
    #[serde(rename = "webdav", rename_all = "camelCase")]
    Webdav {
        #[serde(skip_serializing_if = "Option::is_none")]
        username: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        password: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        bearer_token: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        encryption_passphrase: Option<String>,
    },
    #[serde(rename = "s3", rename_all = "camelCase")]
    S3 {
        access_key_id: String,
        secret_access_key: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_token: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        account_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        encryption_passphrase: Option<String>,
    },
    #[serde(rename = "gdrive", rename_all = "camelCase")]
    Gdrive {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_secret: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refresh_token: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        access_token: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        access_token_expires_at: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account_email: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root_folder_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encryption_passphrase: Option<String>,
    },
}

fn deserialize_supported_remote_credentials<'de, D>(
    deserializer: D,
) -> Result<HashMap<String, StoredRemoteCredential>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw_map: HashMap<String, Value> = HashMap::deserialize(deserializer)?;
    let mut out = HashMap::with_capacity(raw_map.len());
    for (name, val) in raw_map {
        if val.get("kind").and_then(Value::as_str) == Some("huma-server") {
            continue;
        }
        let cred = serde_json::from_value::<StoredRemoteCredential>(val).map_err(|err| {
            serde::de::Error::custom(format!("invalid credential entry for remote '{name}': {err}"))
        })?;
        out.insert(name, cred);
    }
    Ok(out)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialsFile {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default, deserialize_with = "deserialize_supported_remote_credentials")]
    pub remotes: HashMap<String, StoredRemoteCredential>,
    #[serde(default)]
    pub encryption: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tailscale_auth_key: Option<String>,
    #[serde(default = "now_iso_string")]
    pub updated_at: String,
}

fn default_schema_version() -> u32 {
    HUMA_SCHEMA_VERSION
}

impl Default for CredentialsFile {
    fn default() -> Self {
        Self {
            schema_version: HUMA_SCHEMA_VERSION,
            remotes: HashMap::new(),
            encryption: HashMap::new(),
            tailscale_auth_key: None,
            updated_at: now_iso_string(),
        }
    }
}

pub fn load_credentials(paths: &HumaPaths) -> IpcResult<CredentialsFile> {
    if !paths.credentials_path.is_file() {
        return Ok(CredentialsFile::default());
    }
    let raw = fs::read_to_string(&paths.credentials_path).map_err(|e| {
        IpcError::io(
            format!("Failed to read {}", paths.credentials_path.display()),
            e,
        )
    })?;
    let parsed: CredentialsFile = serde_json::from_str(&raw)?;
    Ok(parsed)
}

pub fn save_credentials(paths: &HumaPaths, creds: &CredentialsFile) -> IpcResult<()> {
    let mut updated = creds.clone();
    updated.schema_version = HUMA_SCHEMA_VERSION;
    updated.updated_at = now_iso_string();
    let val = serde_json::to_value(&updated)?;
    write_json_atomic(&paths.credentials_path, &val, 0o600)
}

fn has_non_empty_str(opt: &Option<String>) -> bool {
    opt.as_deref().is_some_and(|s| !s.trim().is_empty())
}

pub fn has_remote_credentials(creds: &CredentialsFile, remote_name: &str) -> bool {
    let has_transport_creds = match creds.remotes.get(remote_name) {
        Some(StoredRemoteCredential::Gdrive {
            client_id,
            refresh_token,
            access_token,
            ..
        }) => {
            has_non_empty_str(refresh_token)
                || has_non_empty_str(access_token)
                || has_non_empty_str(client_id)
        }
        Some(_) => true,
        None => false,
    };
    has_transport_creds || has_remote_encryption(creds, remote_name)
}

pub fn has_remote_encryption(creds: &CredentialsFile, remote_name: &str) -> bool {
    if creds
        .encryption
        .get(remote_name)
        .is_some_and(|v| !v.trim().is_empty())
    {
        return true;
    }
    match creds.remotes.get(remote_name) {
        Some(StoredRemoteCredential::Webdav {
            encryption_passphrase: Some(p),
            ..
        })
        | Some(StoredRemoteCredential::S3 {
            encryption_passphrase: Some(p),
            ..
        })
        | Some(StoredRemoteCredential::Gdrive {
            encryption_passphrase: Some(p),
            ..
        }) => !p.trim().is_empty(),
        _ => false,
    }
}

pub fn clear_remote_credentials(paths: &HumaPaths, remote_name: &str) -> IpcResult<(bool, bool)> {
    if !paths.credentials_path.is_file() {
        return Ok((false, false));
    }
    let raw_had_legacy_entry = fs::read_to_string(&paths.credentials_path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| {
            v.get("remotes")
                .and_then(Value::as_object)
                .map(|m| m.contains_key(remote_name))
        })
        .unwrap_or(false);
    let mut creds = load_credentials(paths)?;
    let had_cred_passphrase = match creds.remotes.get(remote_name) {
        Some(StoredRemoteCredential::Webdav {
            encryption_passphrase: Some(p),
            ..
        })
        | Some(StoredRemoteCredential::S3 {
            encryption_passphrase: Some(p),
            ..
        })
        | Some(StoredRemoteCredential::Gdrive {
            encryption_passphrase: Some(p),
            ..
        }) => !p.trim().is_empty(),
        _ => false,
    };
    let removed_creds = creds.remotes.remove(remote_name).is_some() || raw_had_legacy_entry;
    let removed_enc_map = creds.encryption.remove(remote_name).is_some();
    let removed_passphrase = removed_enc_map || had_cred_passphrase;

    if removed_creds || removed_passphrase {
        save_credentials(paths, &creds)?;
    }
    Ok((removed_creds, removed_passphrase))
}

// ---------------------------------------------------------------------------
// Harness Detection — ALL 34 Session-Backed Agents
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
pub struct EnvPathSpec {
    pub var: &'static str,
    pub suffixes: &'static [&'static str],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CustomDetectKind {
    None,
    /// Gemini CLI: ONLY detect when `gemini` binary is on PATH OR `~/.gemini/tmp/*/chats/` exists.
    /// NEVER trigger merely because `~/.gemini/settings.json` or `~/.gemini/` exists.
    GeminiCli,
}

#[derive(Debug, Clone, Copy)]
pub struct HarnessDetectorSpec {
    pub id: &'static str,
    pub display_name: &'static str,
    pub candidate_rel_paths: &'static [&'static str],
    pub ignore_only_files: &'static [&'static str],
    pub binaries: &'static [&'static str],
    pub macos_apps: &'static [&'static str],
    pub env_paths: &'static [EnvPathSpec],
    pub audit_rel_dirs: &'static [&'static str],
    pub custom: CustomDetectKind,
}

pub const HARNESS_DETECTORS: &[HarnessDetectorSpec] = &[
    HarnessDetectorSpec {
        id: "antigravity",
        display_name: "Antigravity",
        candidate_rel_paths: &[
            ".gemini/antigravity/brain",
            ".gemini/antigravity/conversations",
            ".gemini/antigravity/agyhub_summaries_proto.pb",
            ".gemini/antigravity",
            ".gemini/antigravity-insiders/brain",
            ".gemini/antigravity-insiders/conversations",
            ".gemini/antigravity-insiders",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["Antigravity.app"],
        env_paths: &[],
        audit_rel_dirs: &[".gemini/antigravity", ".gemini/antigravity-insiders"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "agy-cli",
        display_name: "Antigravity CLI",
        candidate_rel_paths: &[
            ".gemini/antigravity-cli/brain",
            ".gemini/antigravity-cli/conversations",
            ".gemini/antigravity-cli",
        ],
        ignore_only_files: &[],
        binaries: &["agy"],
        macos_apps: &[],
        env_paths: &[],
        audit_rel_dirs: &[".gemini/antigravity-cli"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "claude-code",
        display_name: "Claude Code",
        candidate_rel_paths: &[".claude/projects", ".claude"],
        ignore_only_files: &[".credentials.json"],
        binaries: &["claude"],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "CLAUDE_CONFIG_DIR",
            suffixes: &["projects", ""],
        }],
        audit_rel_dirs: &[".claude"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "claude-desktop",
        display_name: "Claude Desktop",
        candidate_rel_paths: &[
            "Library/Application Support/Claude/local-agent-mode-sessions",
            "Library/Application Support/Claude-3p/local-agent-mode-sessions",
            "Library/Application Support/Claude",
            "Library/Application Support/Claude-3p",
            ".config/Claude",
            "AppData/Roaming/Claude",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["Claude.app"],
        env_paths: &[],
        audit_rel_dirs: &[
            "Library/Application Support/Claude",
            "Library/Application Support/Claude-3p",
            ".config/Claude",
            "AppData/Roaming/Claude",
        ],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "codex",
        display_name: "Codex",
        candidate_rel_paths: &[".codex/sessions", ".codex/archived_sessions", ".codex"],
        ignore_only_files: &["auth.json"],
        binaries: &["codex"],
        macos_apps: &["Codex.app"],
        env_paths: &[EnvPathSpec {
            var: "CODEX_HOME",
            suffixes: &["sessions", ""],
        }],
        audit_rel_dirs: &[".codex"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "gemini-cli",
        display_name: "Gemini CLI",
        candidate_rel_paths: &[],
        ignore_only_files: &[],
        binaries: &["gemini"],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "GEMINI_CLI_HOME",
            suffixes: &[],
        }],
        audit_rel_dirs: &[".gemini/tmp"],
        custom: CustomDetectKind::GeminiCli,
    },
    HarnessDetectorSpec {
        id: "kimi",
        display_name: "Kimi Code",
        candidate_rel_paths: &[
            ".kimi-code/sessions",
            ".kimi-code",
            ".kimi/sessions",
            ".kimi",
        ],
        ignore_only_files: &[],
        binaries: &["kimi"],
        macos_apps: &[],
        env_paths: &[
            EnvPathSpec {
                var: "KIMI_CODE_HOME",
                suffixes: &["sessions", ""],
            },
            EnvPathSpec {
                var: "KIMI_SHARE_DIR",
                suffixes: &["sessions", ""],
            },
        ],
        audit_rel_dirs: &[".kimi-code", ".kimi"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "zcode",
        display_name: "ZCode",
        candidate_rel_paths: &[
            ".zcode/cli/db/db.sqlite",
            ".zcode/cli",
            ".zcode/v2",
            ".zcode",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &[],
        env_paths: &[],
        audit_rel_dirs: &[".zcode"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "pi",
        display_name: "Pi",
        candidate_rel_paths: &[".pi/agent/sessions", ".pi/agent", ".pi"],
        ignore_only_files: &[],
        binaries: &["pi"],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "PI_CODING_AGENT_DIR",
            suffixes: &["sessions", ""],
        }],
        audit_rel_dirs: &[".pi"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "pi-desktop",
        display_name: "Pi Desktop",
        candidate_rel_paths: &[
            ".pi-desktop/pi.sqlite",
            ".pi-desktop/sessions",
            ".pi-desktop",
            "Library/Application Support/pi-desktop",
            ".config/pi-desktop",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["PI-Desktop.app", "Pi Desktop.app"],
        env_paths: &[EnvPathSpec {
            var: "PI_DESKTOP_DATA_DIR",
            suffixes: &["pi.sqlite", ""],
        }],
        audit_rel_dirs: &[
            ".pi-desktop",
            "Library/Application Support/pi-desktop",
            ".config/pi-desktop",
        ],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "omp",
        display_name: "oh-my-pi",
        candidate_rel_paths: &[
            ".omp/agent/sessions",
            ".omp/agent",
            ".omp/profiles",
            ".local/share/omp/sessions",
        ],
        ignore_only_files: &[],
        binaries: &["omp"],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "XDG_DATA_HOME",
            suffixes: &["omp/sessions"],
        }],
        audit_rel_dirs: &[".omp", ".local/share/omp"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "stepcode",
        display_name: "StepCode",
        // Dir-only detection: NEVER probe `step` binary (collides with Smallstep CLI).
        candidate_rel_paths: &[".stepcode/agent/sessions", ".stepcode/agent", ".stepcode"],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "STEP_CODING_AGENT_DIR",
            suffixes: &["agent/sessions", "sessions", ""],
        }],
        audit_rel_dirs: &[".stepcode"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "raft",
        display_name: "Raft",
        candidate_rel_paths: &[".slock/agents"],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "SLOCK_HOME",
            suffixes: &["agents"],
        }],
        audit_rel_dirs: &[".slock/agents"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "cindy",
        display_name: "Cindy",
        candidate_rel_paths: &[
            "Library/Application Support/Cindy/pi-agent-home/sessions",
            "Library/Application Support/CindyGlobal/pi-agent-home/sessions",
            "Library/Application Support/Cindy",
            "Library/Application Support/CindyGlobal",
            ".config/Cindy",
            ".config/CindyGlobal",
            "AppData/Roaming/Cindy",
            "AppData/Roaming/CindyGlobal",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["Cindy.app", "CindyGlobal.app"],
        env_paths: &[],
        audit_rel_dirs: &[
            "Library/Application Support/Cindy",
            "Library/Application Support/CindyGlobal",
            ".config/Cindy",
            ".config/CindyGlobal",
            "AppData/Roaming/Cindy",
            "AppData/Roaming/CindyGlobal",
        ],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "workbuddy",
        display_name: "WorkBuddy",
        candidate_rel_paths: &[
            ".workbuddy/projects",
            ".workbuddy/workbuddy.db",
            ".workbuddy",
            "Library/Application Support/WorkBuddy",
            ".config/workbuddy",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["WorkBuddy.app"],
        env_paths: &[EnvPathSpec {
            var: "WORKBUDDY_CONFIG_DIR",
            suffixes: &["projects", ""],
        }],
        audit_rel_dirs: &[
            ".workbuddy",
            "Library/Application Support/WorkBuddy",
            ".config/workbuddy",
        ],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "workbuddy-ai",
        display_name: "WorkBuddy AI",
        candidate_rel_paths: &[".workbuddy-ai/projects", ".workbuddy-ai"],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["WorkBuddy AI.app"],
        env_paths: &[],
        audit_rel_dirs: &[".workbuddy-ai"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "codebuddy",
        display_name: "CodeBuddy",
        candidate_rel_paths: &[".codebuddy/projects", ".codebuddy"],
        ignore_only_files: &[],
        binaries: &["codebuddy"],
        macos_apps: &["CodeBuddy.app"],
        env_paths: &[EnvPathSpec {
            var: "CODEBUDDY_CONFIG_DIR",
            suffixes: &["projects", ""],
        }],
        audit_rel_dirs: &[".codebuddy"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "opencode",
        display_name: "OpenCode",
        candidate_rel_paths: &[
            ".local/share/opencode/opencode.db",
            ".local/share/opencode/storage",
            ".config/opencode",
            "Library/Application Support/opencode",
        ],
        ignore_only_files: &[],
        binaries: &["opencode"],
        macos_apps: &[],
        env_paths: &[
            EnvPathSpec {
                var: "OPENCODE_CONFIG_DIR",
                suffixes: &[""],
            },
            EnvPathSpec {
                var: "XDG_DATA_HOME",
                suffixes: &["opencode/opencode.db", "opencode/storage"],
            },
        ],
        audit_rel_dirs: &[
            ".local/share/opencode",
            ".config/opencode",
            "Library/Application Support/opencode",
        ],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "cursor",
        display_name: "Cursor",
        // `~/.cursor` is shared with extensions/rules; require dedicated subpaths, bin, or Cursor.app.
        candidate_rel_paths: &[
            ".cursor/projects",
            ".cursor/chats",
            ".cursor/cli-config.json",
        ],
        ignore_only_files: &[],
        binaries: &["cursor-agent"],
        macos_apps: &["Cursor.app"],
        env_paths: &[EnvPathSpec {
            var: "CURSOR_CONFIG_DIR",
            suffixes: &["chats", "projects", "cli-config.json"],
        }],
        audit_rel_dirs: &[".cursor/projects", ".cursor/chats"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "cline",
        display_name: "Cline",
        candidate_rel_paths: &[
            ".cline/data/sessions",
            ".cline/data/settings/providers.json",
            ".cline/data",
        ],
        ignore_only_files: &[],
        binaries: &["cline"],
        macos_apps: &[],
        env_paths: &[
            EnvPathSpec {
                var: "CLINE_SESSION_DATA_DIR",
                suffixes: &[""],
            },
            EnvPathSpec {
                var: "CLINE_DIR",
                suffixes: &["data/sessions", "data"],
            },
        ],
        audit_rel_dirs: &[".cline/data/sessions", ".cline/data"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "droid",
        display_name: "Droid",
        candidate_rel_paths: &[
            ".factory/sessions",
            ".factory/settings.json",
            ".factory/config.json",
        ],
        ignore_only_files: &[],
        binaries: &["droid"],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "FACTORY_HOME_OVERRIDE",
            suffixes: &[".factory/sessions", ".factory/settings.json"],
        }],
        audit_rel_dirs: &[".factory/sessions"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "grok",
        display_name: "Grok Build",
        candidate_rel_paths: &[".grok/sessions", ".grok/config.toml"],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "GROK_HOME",
            suffixes: &["sessions", "config.toml"],
        }],
        audit_rel_dirs: &[".grok/sessions"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "qoder",
        display_name: "Qoder",
        // `~/.qoder` can be shared; require dedicated projects/settings, `qodercli`, or `Qoder.app`.
        candidate_rel_paths: &[".qoder/projects", ".qoder/settings.json"],
        ignore_only_files: &[],
        binaries: &["qodercli"],
        macos_apps: &["Qoder.app"],
        env_paths: &[EnvPathSpec {
            var: "QODER_CONFIG_DIR",
            suffixes: &["projects", "settings.json"],
        }],
        audit_rel_dirs: &[".qoder/projects"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "qoder-cn",
        display_name: "Qoder CN",
        candidate_rel_paths: &[".qoder-cn/projects", ".qoder-cn/settings.json"],
        ignore_only_files: &[],
        binaries: &["qoderclicn"],
        macos_apps: &["Qoder CN.app"],
        env_paths: &[EnvPathSpec {
            var: "QODERCN_CONFIG_DIR",
            suffixes: &["projects", "settings.json"],
        }],
        audit_rel_dirs: &[".qoder-cn/projects"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "dsh",
        display_name: "DeepSeek Harness",
        candidate_rel_paths: &[".dsh/sessions", ".dsh"],
        ignore_only_files: &[],
        binaries: &["dsh"],
        macos_apps: &["DeepSeek Harness.app", "DSH NEXT.app"],
        env_paths: &[EnvPathSpec {
            var: "DSH_HOME",
            suffixes: &["sessions", ""],
        }],
        audit_rel_dirs: &[".dsh"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "hermes",
        display_name: "Hermes Agent",
        candidate_rel_paths: &[
            ".hermes/state.db",
            ".hermes/profiles",
            ".hermes",
            "AppData/Local/hermes",
        ],
        ignore_only_files: &[],
        binaries: &["hermes"],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "HERMES_HOME",
            suffixes: &["state.db", ""],
        }],
        audit_rel_dirs: &[".hermes", "AppData/Local/hermes"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "devin",
        display_name: "Devin",
        candidate_rel_paths: &[
            ".local/share/devin/cli",
            ".config/devin",
            "AppData/Roaming/devin",
        ],
        ignore_only_files: &[],
        binaries: &["devin"],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "DEVIN_SESSIONS_DIR",
            suffixes: &["cli", ""],
        }],
        audit_rel_dirs: &[
            ".local/share/devin/cli",
            ".config/devin",
            "AppData/Roaming/devin",
        ],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "minimax-code",
        display_name: "MiniMax Code",
        candidate_rel_paths: &[".minimax/v2/sessions", ".minimax"],
        ignore_only_files: &[],
        binaries: &["mcode"],
        macos_apps: &["MiniMax Code.app"],
        env_paths: &[EnvPathSpec {
            var: "MINIMAX_DATA_DIR",
            suffixes: &["v2/sessions", ""],
        }],
        audit_rel_dirs: &[".minimax"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "dim",
        display_name: "Dim",
        candidate_rel_paths: &[".dimcode-alpha/rust/dimcode.sqlite", ".dimcode-alpha"],
        ignore_only_files: &[],
        binaries: &["dima"],
        macos_apps: &[],
        env_paths: &[EnvPathSpec {
            var: "DIMCODE_HOME",
            suffixes: &["rust/dimcode.sqlite", ""],
        }],
        audit_rel_dirs: &[".dimcode-alpha"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "liveagent",
        display_name: "LiveAgent",
        candidate_rel_paths: &[
            ".liveagent/sessions",
            ".liveagent",
            "AppData/Local/LiveAgent",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["LiveAgent.app"],
        env_paths: &[
            EnvPathSpec {
                var: "LIVEAGENT_HOME",
                suffixes: &["sessions", ""],
            },
            EnvPathSpec {
                var: "K_BRAIN_HOME",
                suffixes: &["sessions", ""],
            },
        ],
        audit_rel_dirs: &[".liveagent", "AppData/Local/LiveAgent"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "alma",
        display_name: "Alma",
        candidate_rel_paths: &[
            "Library/Application Support/alma/chat_threads.db",
            "Library/Application Support/alma",
            ".config/alma",
            "AppData/Roaming/alma",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["Alma.app"],
        env_paths: &[],
        audit_rel_dirs: &[
            "Library/Application Support/alma",
            ".config/alma",
            "AppData/Roaming/alma",
        ],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "openmausbot",
        display_name: "OpenMausBot",
        candidate_rel_paths: &[
            ".openmausbot/messages.db",
            ".openmausbot",
            "AppData/Local/openmausbot",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &["OpenMausBot.app"],
        env_paths: &[EnvPathSpec {
            var: "OMB_DATA_DIR",
            suffixes: &["messages.db", ""],
        }],
        audit_rel_dirs: &[".openmausbot", "AppData/Local/openmausbot"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "catpaw",
        display_name: "CatPaw",
        candidate_rel_paths: &[
            ".sankuai/CatPawAI/sqliteDB/globalCache.sqlite",
            ".sankuai/CatPawAI",
        ],
        ignore_only_files: &[],
        binaries: &[],
        macos_apps: &[],
        env_paths: &[],
        audit_rel_dirs: &[".sankuai/CatPawAI"],
        custom: CustomDetectKind::None,
    },
    HarnessDetectorSpec {
        id: "t3code",
        display_name: "T3 Code",
        candidate_rel_paths: &[
            ".t3/userdata/statev2.sqlite",
            ".t3/userdata/state.sqlite",
            ".t3/userdata",
            ".t3/bin/t3",
        ],
        ignore_only_files: &[],
        binaries: &["t3", "t3code"],
        macos_apps: &[
            "T3 Code.app",
            "T3 Code (Beta).app",
            "T3 Code (Alpha).app",
            "T3 Code (Dev).app",
        ],
        env_paths: &[
            EnvPathSpec {
                var: "T3CODE_STATE_DIR",
                suffixes: &[
                    "statev2.sqlite",
                    "state.sqlite",
                    "userdata/statev2.sqlite",
                    "userdata/state.sqlite",
                    "",
                ],
            },
            EnvPathSpec {
                var: "T3CODE_HOME",
                suffixes: &[
                    "userdata/statev2.sqlite",
                    "userdata/state.sqlite",
                    "statev2.sqlite",
                    "state.sqlite",
                    "userdata",
                    "bin/t3",
                    "",
                ],
            },
            EnvPathSpec {
                var: "T3CODE_BASE_DIR",
                suffixes: &[
                    "userdata/statev2.sqlite",
                    "userdata/state.sqlite",
                    "statev2.sqlite",
                    "state.sqlite",
                    "userdata",
                    "bin/t3",
                    "",
                ],
            },
        ],
        audit_rel_dirs: &[".t3/userdata", ".t3"],
        custom: CustomDetectKind::None,
    },
];

/// Configurable probing context for deterministic isolated unit testing AND full runtime detection.
pub struct HarnessProbeContext<'a> {
    pub base_home: &'a Path,
    pub probe_system_path: bool,
    pub extra_path_dirs: &'a [PathBuf],
    pub app_dirs: &'a [PathBuf],
    pub read_env: bool,
}

impl<'a> HarnessProbeContext<'a> {
    fn find_binary(&self, name: &str) -> Option<PathBuf> {
        for dir in self.extra_path_dirs {
            let candidate = dir.join(name);
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
            #[cfg(windows)]
            {
                for ext in [".exe", ".cmd", ".bat"] {
                    let win_cand = dir.join(format!("{name}{ext}"));
                    if is_executable_file(&win_cand) {
                        return Some(win_cand);
                    }
                }
            }
        }
        if self.probe_system_path {
            return find_binary_in_path(name, None);
        }
        None
    }

    fn find_macos_app(&self, app_name: &str) -> Option<PathBuf> {
        for dir in self.app_dirs {
            let bundle = dir.join(app_name);
            if bundle.is_dir() {
                return Some(bundle);
            }
        }
        None
    }
}

/// Returns `true` when `dir` is a directory that contains at least one entry AND every entry
/// belongs to `ignore_only_files` (or `.DS_Store`), e.g. leftover `.credentials.json` or `auth.json`.
pub(crate) fn dir_contains_only_ignored_files(dir: &Path, ignore_only_files: &[&str]) -> bool {
    if ignore_only_files.is_empty() || !dir.is_dir() {
        return false;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    let mut saw_any = false;
    for entry in entries.flatten() {
        saw_any = true;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str == ".DS_Store" || ignore_only_files.contains(&name_str.as_ref()) {
            continue;
        }
        return false;
    }
    saw_any
}

/// Checks whether `<gemini_home>/.gemini/tmp` contains a project subdirectory with a `chats/` dir.
pub(crate) fn find_gemini_cli_chats_root(gemini_home: &Path) -> Option<PathBuf> {
    let tmp_dir = gemini_home.join(".gemini").join("tmp");
    if !tmp_dir.is_dir() {
        return None;
    }
    let entries = fs::read_dir(&tmp_dir).ok()?;
    for entry in entries.flatten() {
        let sub = entry.path();
        if sub.is_dir() && sub.join("chats").is_dir() {
            return Some(tmp_dir);
        }
    }
    None
}

fn detect_single_harness(spec: &HarnessDetectorSpec, ctx: &HarnessProbeContext<'_>) -> Option<PathBuf> {
    if spec.custom == CustomDetectKind::GeminiCli {
        // 1. Check $GEMINI_CLI_HOME/.gemini/tmp/*/chats/ when env probing is enabled
        if ctx.read_env {
            if let Ok(env_home) = std::env::var("GEMINI_CLI_HOME") {
                let trimmed = env_home.trim();
                if !trimmed.is_empty() {
                    if let Some(root) = find_gemini_cli_chats_root(&expand_tilde(trimmed)) {
                        return Some(root);
                    }
                }
            }
        }
        // 2. Check <base_home>/.gemini/tmp/*/chats/
        if let Some(root) = find_gemini_cli_chats_root(ctx.base_home) {
            return Some(root);
        }
        // 3. Check `gemini` binary on PATH (enriched PATH at runtime, extra_path_dirs in tests)
        if let Some(bin) = ctx.find_binary("gemini") {
            let tmp_dir = ctx.base_home.join(".gemini").join("tmp");
            return Some(if tmp_dir.is_dir() { tmp_dir } else { bin });
        }
        return None;
    }

    // 1. Environment variable overrides (only when enabled)
    if ctx.read_env {
        for env_spec in spec.env_paths {
            if let Ok(raw_val) = std::env::var(env_spec.var) {
                let trimmed = raw_val.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let base = expand_tilde(trimmed);
                if env_spec.suffixes.is_empty() {
                    if base.exists() && !dir_contains_only_ignored_files(&base, spec.ignore_only_files) {
                        return Some(base);
                    }
                } else {
                    for suffix in env_spec.suffixes {
                        let cand = if suffix.is_empty() {
                            base.clone()
                        } else {
                            base.join(suffix)
                        };
                        if cand.exists()
                            && !dir_contains_only_ignored_files(&cand, spec.ignore_only_files)
                        {
                            return Some(cand);
                        }
                    }
                }
            }
        }
    }

    // 2. Dedicated local data directories / marker files under `base_home`
    for rel in spec.candidate_rel_paths {
        let full = ctx.base_home.join(rel);
        if full.exists() && !dir_contains_only_ignored_files(&full, spec.ignore_only_files) {
            return Some(full);
        }
    }

    // 3. CLI binary on enriched PATH (or test extra_path_dirs)
    for bin_name in spec.binaries {
        if let Some(bin_path) = ctx.find_binary(bin_name) {
            return Some(bin_path);
        }
    }

    // 4. macOS desktop app bundle in /Applications or ~/Applications
    for app_name in spec.macos_apps {
        if let Some(app_path) = ctx.find_macos_app(app_name) {
            return Some(app_path);
        }
    }

    None
}

pub fn detect_harnesses_with_context(
    paths: &HumaPaths,
    ctx: &HarnessProbeContext<'_>,
) -> DetectHarnessesResponse {
    let config_harnesses: Map<String, Value> = paths
        .config_path
        .is_file()
        .then(|| read_json_object(&paths.config_path).ok())
        .flatten()
        .and_then(|root| root.get("harnesses").and_then(Value::as_object).cloned())
        .unwrap_or_default();

    let mut items = Vec::with_capacity(HARNESS_DETECTORS.len());
    for spec in HARNESS_DETECTORS {
        let detected_dir = detect_single_harness(spec, ctx);
        let entry = config_harnesses.get(spec.id);
        let enabled = entry
            .and_then(|v| v.get("enabled"))
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let auto_mirror_mode = resolve_harness_auto_mirror_mode(spec.id, entry);
        let auto_mirror = auto_mirror_mode.is_enabled();

        items.push(HarnessDetectionItem {
            harness: spec.id.to_string(),
            display_name: spec.display_name.to_string(),
            detected: detected_dir.is_some(),
            enabled,
            data_dir: detected_dir.map(|p| p.to_string_lossy().into_owned()),
            auto_mirror,
            auto_mirror_mode,
            supports_cross_agent_mirror: supports_cross_agent_mirror(spec.id),
            supports_native_auto_mirror: supports_native_auto_mirror(spec.id),
            pending_antigravity_restart: false,
            mirrored_sessions_count: 0,
        });
    }

    DetectHarnessesResponse { harnesses: items }
}

pub fn detect_harnesses(paths: &HumaPaths) -> DetectHarnessesResponse {
    let base_home = harness_home_dir();
    let app_dirs: Vec<PathBuf> = {
        #[cfg(target_os = "macos")]
        {
            vec![PathBuf::from("/Applications"), base_home.join("Applications")]
        }
        #[cfg(not(target_os = "macos"))]
        {
            Vec::new()
        }
    };
    let ctx = HarnessProbeContext {
        base_home: &base_home,
        probe_system_path: true,
        extra_path_dirs: &[],
        app_dirs: &app_dirs,
        read_env: true,
    };
    detect_harnesses_with_context(paths, &ctx)
}

/// Isolated harness detection rooted strictly at `base_home` (checks `<base_home>` data dirs,
/// `<base_home>/.local/bin` binaries, and `<base_home>/Applications` bundles without leaking
/// host PATH or `/Applications`).
pub fn detect_harnesses_in_home(paths: &HumaPaths, base_home: &Path) -> DetectHarnessesResponse {
    let extra_bins = [base_home.join(".local").join("bin")];
    let app_dirs = [base_home.join("Applications")];
    let ctx = HarnessProbeContext {
        base_home,
        probe_system_path: false,
        extra_path_dirs: &extra_bins,
        app_dirs: &app_dirs,
        read_env: false,
    };
    detect_harnesses_with_context(paths, &ctx)
}

/// Reads an optional update config field from `~/.huma/config.json` safely.
pub fn read_update_config_value(paths: &HumaPaths) -> Value {
    if !paths.config_path.is_file() {
        return json!({});
    }
    read_json_object(&paths.config_path)
        .ok()
        .and_then(|root| root.get("update").cloned())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}))
}

/// Persists update preference keys into `~/.huma/config.json` preserving all other keys.
pub fn merge_update_config_fields(paths: &HumaPaths, updates: Map<String, Value>) -> IpcResult<()> {
    if !paths.config_path.is_file() {
        return Ok(());
    }
    let patch = ConfigPatch {
        update: Some(Value::Object(updates)),
        ..Default::default()
    };
    let _ = update_config(paths, &patch)?;
    Ok(())
}
