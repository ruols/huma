use crate::generic::sqlite_driver::{
    list_sqlite_columns, sql_value_to_json, with_readonly_sqlite_or_default,
};
use crate::generic::utils::{
    file_url_to_path, normalize_timestamp_str, now_iso, safe_stat_mtime_iso,
};
use crate::tier1::antigravity::proto_wire::extract_raw_summary_from_summaries_proto;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AntigravitySummaryRow {
    pub conversation_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub preview: String,
    #[serde(default)]
    pub step_count: u64,
    #[serde(default)]
    pub last_modified_time: String,
    #[serde(default)]
    pub workspace_paths: Vec<String>,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub project_id: String,
    #[serde(default)]
    pub parent_conversation_id: String,
    #[serde(default)]
    pub nesting_depth: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_user_input_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_user_input_step_index: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_data_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BrainConversationDir {
    pub conversation_id: String,
    pub dir_path: PathBuf,
    pub transcript_path: Option<PathBuf>,
    pub mtime_iso: String,
}

/// Parses `workspace_uris` from `conversation_summaries.db` (either a JSON array of `file://`
/// strings or a single URI/path string) into deduplicated local filesystem paths.
pub fn parse_workspace_uris(raw: Option<&str>) -> Vec<String> {
    let Some(raw_str) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Vec::new();
    };

    let uris: Vec<String> = if raw_str.starts_with('[') {
        serde_json::from_str::<Vec<Value>>(raw_str)
            .ok()
            .map(|arr| {
                arr.into_iter()
                    .filter_map(|v| v.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default()
    } else {
        vec![raw_str.to_string()]
    };

    let mut paths = Vec::new();
    for uri in uris {
        let cleaned = uri.trim();
        if cleaned.is_empty() {
            continue;
        }
        let local = file_url_to_path(cleaned);
        if !paths.contains(&local) {
            paths.push(local);
        }
    }
    paths
}

fn normalize_sqlite_ts_or_now(raw: Option<&str>) -> String {
    raw.and_then(normalize_timestamp_str)
        .unwrap_or_else(now_iso)
}

/// Safely reads `conversation_summaries.db` in strict read-only mode (with WAL temp snapshot
/// fallback). Supports both legacy 12-column and Antigravity 2.36 21-column schemas.
/// Returns an empty vector on missing or corrupt databases without crashing.
pub fn read_antigravity_summaries(base_dir: &Path) -> Vec<AntigravitySummaryRow> {
    let db_path = base_dir.join("conversation_summaries.db");
    if !db_path.is_file() {
        return Vec::new();
    }

    with_readonly_sqlite_or_default(&db_path, Vec::new(), |conn| {
        let cols = list_sqlite_columns(conn, "conversation_summaries");
        if !cols.contains("conversation_id") {
            return Ok(Vec::new());
        }

        const ALL_WANTED: &[&str] = &[
            "conversation_id",
            "title",
            "preview",
            "step_count",
            "last_modified_time",
            "workspace_uris",
            "status",
            "source",
            "project_id",
            "agent_name",
            "parent_conversation_id",
            "nesting_depth",
            "last_user_input_time",
            "last_user_input_step_index",
            "app_data_dir",
            "group_id",
        ];

        let wanted: Vec<&str> = ALL_WANTED
            .iter()
            .copied()
            .filter(|c| cols.contains(*c))
            .collect();

        let order_by = if cols.contains("last_modified_time") {
            " ORDER BY last_modified_time DESC"
        } else {
            ""
        };
        let sql = format!(
            "SELECT {} FROM conversation_summaries{order_by}",
            wanted.join(", ")
        );

        let mut stmt = conn.prepare(&sql)?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();

        while let Some(row) = rows.next()? {
            let mut map = Map::new();
            for (idx, col_name) in wanted.iter().enumerate() {
                if let Ok(v) = row.get_ref(idx) {
                    map.insert((*col_name).to_string(), sql_value_to_json(v));
                }
            }

            let Some(conv_id) = map
                .get("conversation_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
            else {
                continue;
            };

            let get_str = |k: &str| -> String {
                map.get(k)
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            };
            let get_opt_str = |k: &str| -> Option<String> {
                if cols.contains(k) {
                    Some(
                        map.get(k)
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    )
                } else {
                    None
                }
            };
            let get_i64 = |k: &str| -> Option<i64> {
                map.get(k).and_then(|v| {
                    v.as_i64()
                        .or_else(|| v.as_f64().map(|f| f as i64))
                        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
                })
            };

            let last_user_input_time = if cols.contains("last_user_input_time") {
                map.get("last_user_input_time")
                    .and_then(Value::as_str)
                    .and_then(normalize_timestamp_str)
            } else {
                None
            };

            let last_user_input_step_index = if cols.contains("last_user_input_step_index") {
                get_i64("last_user_input_step_index")
            } else {
                None
            };

            out.push(AntigravitySummaryRow {
                conversation_id: conv_id,
                title: get_str("title"),
                preview: get_str("preview"),
                step_count: get_i64("step_count").unwrap_or(0).max(0) as u64,
                last_modified_time: normalize_sqlite_ts_or_now(
                    map.get("last_modified_time").and_then(Value::as_str),
                ),
                workspace_paths: parse_workspace_uris(
                    map.get("workspace_uris").and_then(Value::as_str),
                ),
                status: get_str("status"),
                project_id: get_str("project_id"),
                parent_conversation_id: get_str("parent_conversation_id"),
                nesting_depth: get_i64("nesting_depth").unwrap_or(0),
                source: get_opt_str("source"),
                agent_name: get_opt_str("agent_name"),
                last_user_input_time,
                last_user_input_step_index,
                app_data_dir: get_opt_str("app_data_dir"),
                group_id: get_opt_str("group_id"),
            });
        }

        Ok(out)
    })
}

/// Safely reads Antigravity logical project display names (`project_id -> project_name`)
/// from `~/.gemini/config/projects/*.json` (the authoritative real-time project metadata store).
/// Returns an empty map cleanly when the directory is absent or unreadable.
pub fn read_antigravity_config_project_names(gemini_dir: &Path) -> HashMap<String, String> {
    let projects_dir = gemini_dir.join("config").join("projects");
    let Ok(read_dir) = fs::read_dir(&projects_dir) else {
        return HashMap::new();
    };

    let mut names = HashMap::new();
    for entry in read_dir.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_file() {
            continue;
        }
        let path = entry.path();
        let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
            continue;
        };
        if !ext.eq_ignore_ascii_case("json") {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let pid = obj
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .or_else(|| {
                path.file_stem()
                    .and_then(|s| s.to_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
            });
        let pname = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let (Some(id), Some(name)) = (pid, pname) {
            if id != "outside-of-project" {
                names.insert(id, name.to_string());
            }
        }
    }
    names
}

/// Safely reads Antigravity logical project display names (`project_id -> project_name`)
/// from `conversation_summaries.db` by joining `conversation_summaries` with `conversations_fts`.
/// Returns an empty map cleanly when the database or `conversations_fts` table is absent.
pub fn read_antigravity_project_names(base_dir: &Path) -> HashMap<String, String> {
    let db_path = base_dir.join("conversation_summaries.db");
    if !db_path.is_file() {
        return HashMap::new();
    }

    with_readonly_sqlite_or_default(&db_path, HashMap::new(), |conn| {
        let summary_cols = list_sqlite_columns(conn, "conversation_summaries");
        let fts_cols = list_sqlite_columns(conn, "conversations_fts");
        if !summary_cols.contains("conversation_id")
            || !summary_cols.contains("project_id")
            || !fts_cols.contains("conversation_id")
            || !fts_cols.contains("project")
        {
            return Ok(HashMap::new());
        }

        let mut stmt = conn.prepare(
            "SELECT cs.project_id, f.project
             FROM conversation_summaries cs
             JOIN conversations_fts f ON cs.conversation_id = f.conversation_id
             WHERE cs.project_id IS NOT NULL
               AND trim(cs.project_id) != ''
               AND trim(cs.project_id) != 'outside-of-project'
               AND f.project IS NOT NULL
               AND trim(f.project) != ''",
        )?;

        let mut rows = stmt.query([])?;
        let mut names = HashMap::new();
        while let Some(row) = rows.next()? {
            let pid = row.get::<_, String>(0).unwrap_or_default();
            let pname = row.get::<_, String>(1).unwrap_or_default();
            let pid = pid.trim();
            let pname = pname.trim();
            if !pid.is_empty() && !pname.is_empty() {
                names
                    .entry(pid.to_string())
                    .or_insert_with(|| pname.to_string());
            }
        }
        Ok(names)
    })
}

/// Safely extracts the raw `CascadeTrajectorySummary` protobuf blob for `conversation_id`
/// from `conversation_summaries.db` (`raw_summary` column), falling back to
/// `agyhub_summaries_proto.pb` / `jetbox_summaries_proto.pb`.
pub fn read_conversation_raw_summary_blob(
    base_dir: &Path,
    conversation_id: &str,
) -> Option<Vec<u8>> {
    let db_path = base_dir.join("conversation_summaries.db");
    if db_path.is_file() {
        let from_db = with_readonly_sqlite_or_default(&db_path, None, |conn| {
            let cols = list_sqlite_columns(conn, "conversation_summaries");
            if !cols.contains("raw_summary") {
                return Ok(None);
            }
            let mut stmt = conn.prepare(
                "SELECT raw_summary FROM conversation_summaries WHERE conversation_id = ?1 LIMIT 1",
            )?;
            let mut rows = stmt.query([conversation_id])?;
            if let Some(row) = rows.next()? {
                if let Ok(Some(blob)) = row.get::<_, Option<Vec<u8>>>(0) {
                    if !blob.is_empty() {
                        return Ok(Some(blob));
                    }
                }
            }
            Ok(None)
        });
        if from_db.is_some() {
            return from_db;
        }
    }

    for proto_filename in ["agyhub_summaries_proto.pb", "jetbox_summaries_proto.pb"] {
        let proto_path = base_dir.join(proto_filename);
        if !proto_path.is_file() {
            continue;
        }
        if let Ok(bytes) = fs::read(&proto_path) {
            if let Some(extracted) =
                extract_raw_summary_from_summaries_proto(&bytes, conversation_id)
            {
                if !extracted.is_empty() {
                    return Some(extracted);
                }
            }
        }
    }

    None
}

/// Lists conversation directories directly present under `<base_dir>/brain/`.
pub fn list_brain_conversation_dirs(base_dir: &Path) -> Vec<BrainConversationDir> {
    let brain_dir = base_dir.join("brain");
    let Ok(read_dir) = fs::read_dir(&brain_dir) else {
        return Vec::new();
    };

    let mut results = Vec::new();
    for entry in read_dir.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }

        let dir_path = entry.path();
        let candidates = [
            dir_path
                .join(".system_generated")
                .join("logs")
                .join("transcript.jsonl"),
            dir_path
                .join(".system_generated")
                .join("logs")
                .join("transcript_full.jsonl"),
            dir_path.join("transcript_full.jsonl"),
            dir_path.join("transcript.jsonl"),
        ];
        let matched_transcript = candidates.into_iter().find(|p| p.is_file());
        let stat_target = matched_transcript.as_deref().unwrap_or(dir_path.as_path());
        let mtime_iso = safe_stat_mtime_iso(stat_target);

        results.push(BrainConversationDir {
            conversation_id: name,
            dir_path,
            transcript_path: matched_transcript,
            mtime_iso,
        });
    }

    results.sort_by(|a, b| b.mtime_iso.cmp(&a.mtime_iso));
    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use tempfile::TempDir;

    #[test]
    fn reads_antigravity_project_names_from_fts_and_handles_missing_fts() {
        let tmp = TempDir::new().unwrap();
        let db_path = tmp.path().join("conversation_summaries.db");

        // Legacy DB without conversations_fts returns empty map without error
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE conversation_summaries (
                    conversation_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL DEFAULT ''
                );
                INSERT INTO conversation_summaries VALUES ('c1', 'proj-1');",
            )
            .unwrap();
        }
        assert!(read_antigravity_project_names(tmp.path()).is_empty());

        // DB with conversations_fts resolves project_id -> display name and skips outside-of-project
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE VIRTUAL TABLE conversations_fts USING fts5(
                    conversation_id UNINDEXED,
                    project
                );
                INSERT INTO conversation_summaries VALUES
                    ('c2', 'proj-2'),
                    ('c3', 'outside-of-project');
                INSERT INTO conversations_fts (conversation_id, project) VALUES
                    ('c1', '家服务器相关'),
                    ('c2', 'Antigravity iOS App'),
                    ('c3', 'Should Ignore');",
            )
            .unwrap();
        }

        let names = read_antigravity_project_names(tmp.path());
        assert_eq!(names.get("proj-1").map(String::as_str), Some("家服务器相关"));
        assert_eq!(
            names.get("proj-2").map(String::as_str),
            Some("Antigravity iOS App")
        );
        assert!(!names.contains_key("outside-of-project"));
    }

    #[test]
    fn reads_antigravity_config_project_names_from_json_files() {
        let tmp = TempDir::new().unwrap();
        assert!(read_antigravity_config_project_names(tmp.path()).is_empty());

        let proj_dir = tmp.path().join("config").join("projects");
        fs::create_dir_all(&proj_dir).unwrap();
        fs::write(
            proj_dir.join("5f5c3983-0078-43e2-b6d2-9356717c96c0.json"),
            r#"{"id":"5f5c3983-0078-43e2-b6d2-9356717c96c0","name":"代理软件"}"#,
        )
        .unwrap();
        fs::write(
            proj_dir.join("5da8df41-3ac9-42a7-9ea6-16cd3b20b270.json"),
            r#"{"id":"5da8df41-3ac9-42a7-9ea6-16cd3b20b270","name":"多Agent同步"}"#,
        )
        .unwrap();
        fs::write(
            proj_dir.join("outside-of-project.json"),
            r#"{"id":"outside-of-project","name":"Ignored"}"#,
        )
        .unwrap();
        fs::write(proj_dir.join("broken.json"), "not valid json").unwrap();

        let names = read_antigravity_config_project_names(tmp.path());
        assert_eq!(
            names
                .get("5f5c3983-0078-43e2-b6d2-9356717c96c0")
                .map(String::as_str),
            Some("代理软件")
        );
        assert_eq!(
            names
                .get("5da8df41-3ac9-42a7-9ea6-16cd3b20b270")
                .map(String::as_str),
            Some("多Agent同步")
        );
        assert!(!names.contains_key("outside-of-project"));
    }
}
