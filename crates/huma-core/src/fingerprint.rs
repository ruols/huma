use crate::hash::sha256_hex;
use crate::ids::{display_slugify, ProjectId, GLOBAL_PROJECT_ID};
use crate::model::ProjectKind;
use crate::tcc::{
    default_home_dir_lexical, is_macos_tcc_protected_path_for, is_tcc_protected_or_symlink_for,
    normalize_mac_lexical_path,
};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::process::Command;
use url::Url;

/// Git metadata discovered for a repository workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitProjectInfo {
    pub repo_root: String,
    pub root_commit: Option<String>,
    pub raw_remote_url: Option<String>,
    pub normalized_remote_url: Option<String>,
    pub head_commit_sha: Option<String>,
    pub branch: Option<String>,
}

/// Resolved canonical project identity for a workspace directory (`PHASE1_SPEC.md` §2.1 & §6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectIdentity {
    /// Immutable v2 ProjectId: `git-<16hex>`, `dir-<16hex>`, or `_global`.
    pub project_id: ProjectId,
    pub name: String,
    pub kind: ProjectKind,
    pub root_path: Option<String>,
    pub git_root_commit: Option<String>,
    pub git_remote_url: Option<String>,
    pub raw_git_remote_url: Option<String>,
    pub code_commit_sha: Option<String>,
    pub code_branch: Option<String>,
}

/// Options controlling platform/home overrides for deterministic cross-platform testing.
#[derive(Debug, Clone)]
pub struct ResolveProjectOptions {
    pub home_dir: Option<String>,
    pub is_macos: bool,
}

// Cannot `#[derive(Default)]`: `is_macos` defaults to `true` on macOS and `false` on
// Linux/Windows, where `cfg!(target_os = "macos")` equals `bool::default()` and triggers
// `clippy::derivable_impls` on non-macOS targets.
#[allow(clippy::derivable_impls)]
impl Default for ResolveProjectOptions {
    fn default() -> Self {
        Self {
            home_dir: None,
            is_macos: cfg!(target_os = "macos"),
        }
    }
}

/// Normalizes a Git remote URL into a canonical `host/path` identifier so SSH, HTTPS,
/// credentials, default ports, `.git` suffixes, and casing differences resolve identically
/// across machines — 100% parity with v1 `normalizeGitRemoteUrl`.
pub fn normalize_git_remote_url(raw_url: Option<&str>) -> Option<String> {
    let trimmed = raw_url?.trim();
    if trimmed.is_empty() {
        return None;
    }

    // 1. file:// URLs
    if let Some(rest) = trimmed.strip_prefix("file://") {
        let cleaned = strip_git_suffix_ci(rest.trim_end_matches('/'));
        return Some(format!("file://{cleaned}"));
    }

    // 2. SCP-like syntax: [user@]host:path/to/repo.git (no "://")
    if !trimmed.contains("://") {
        if let Some((host, path)) = parse_scp_remote(trimmed) {
            let repo_path = strip_git_suffix_ci(path.trim_start_matches('/').trim_end_matches('/'))
                .to_ascii_lowercase();
            return Some(format!("{}/{repo_path}", host.to_ascii_lowercase()));
        }
    }

    // 3. Standard URLs: https://, http://, ssh://, git://
    if has_url_scheme(trimmed) {
        if let Ok(parsed) = Url::parse(trimmed) {
            if let Some(host) = parsed.host_str() {
                let host_lower = host.to_ascii_lowercase();
                let scheme = parsed.scheme();
                let port_suffix = match (scheme, parsed.port()) {
                    ("https", Some(443))
                    | ("http", Some(80))
                    | ("ssh", Some(22))
                    | ("git", Some(9418))
                    | (_, None) => String::new(),
                    (_, Some(port)) => format!(":{port}"),
                };
                let repo_path = strip_git_suffix_ci(
                    parsed.path().trim_start_matches('/').trim_end_matches('/'),
                )
                .to_ascii_lowercase();
                return if repo_path.is_empty() {
                    Some(format!("{host_lower}{port_suffix}"))
                } else {
                    Some(format!("{host_lower}{port_suffix}/{repo_path}"))
                };
            }
        }
    }

    // 4. Local filesystem path remote (e.g. /tmp/origin.git or ../bare.git)
    let cleaned = strip_git_suffix_ci(trimmed.trim_end_matches('/'));
    Some(format!("local:{cleaned}"))
}

fn strip_git_suffix_ci(s: &str) -> &str {
    let bytes = s.as_bytes();
    if bytes.len() >= 4 && bytes[bytes.len() - 4..].eq_ignore_ascii_case(b".git") {
        &s[..bytes.len() - 4]
    } else {
        s
    }
}

fn has_url_scheme(s: &str) -> bool {
    let Some(idx) = s.find("://") else {
        return false;
    };
    let scheme = &s[..idx];
    let mut chars = scheme.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'))
}

fn parse_scp_remote(s: &str) -> Option<(&str, &str)> {
    let colon_idx = s.find(':')?;
    let before = &s[..colon_idx];
    let after = &s[colon_idx + 1..];

    if after.is_empty() || after.starts_with('/') || after.chars().any(char::is_whitespace) {
        return None;
    }

    let host = if let Some(at_idx) = before.rfind('@') {
        let user = &before[..at_idx];
        if user.is_empty() || user.contains('/') || user.chars().any(char::is_whitespace) {
            return None;
        }
        &before[at_idx + 1..]
    } else {
        before
    };

    if host.is_empty()
        || !host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-')
    {
        return None;
    }

    // Reject single-letter Windows drive specs like `C:\foo` or `C:foo`
    if host.len() == 1 && host.chars().next().is_some_and(|c| c.is_ascii_alphabetic()) {
        return None;
    }

    Some((host, after))
}

/// Extracts a human-readable project name from normalized remote URL or local root path.
pub fn extract_project_name(
    normalized_remote_url: Option<&str>,
    root_path: Option<&str>,
) -> String {
    if let Some(remote) = normalized_remote_url {
        if !remote.starts_with("local:") {
            let clean = remote.strip_prefix("file://").unwrap_or(remote);
            if let Some(last) = clean.split('/').rfind(|s| !s.is_empty()) {
                return last.to_string();
            }
        }
    }
    if let Some(root) = root_path {
        let trimmed = root.replace('\\', "/");
        let trimmed = trimmed.trim_end_matches('/');
        if let Some(base) = trimmed.rsplit('/').next() {
            if !base.is_empty() {
                return base.to_string();
            }
        }
    }
    "project".to_string()
}

/// Computes the canonical v2 `ProjectId` (`git-<16hex>` / `dir-<16hex>` / `_global`).
pub fn compute_project_id(
    git_root_commit: Option<&str>,
    git_remote_url: Option<&str>,
    local_path: Option<&str>,
) -> ProjectId {
    let normalized_remote = normalize_git_remote_url(git_remote_url);
    let root_commit = git_root_commit
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let (prefix, seed) = match (root_commit, normalized_remote.as_deref()) {
        (Some(rc), Some(rem)) => ("git", format!("huma:v1:git:{rc}:{rem}")),
        (Some(rc), None) => ("git", format!("huma:v1:root:{rc}")),
        (None, Some(rem)) => ("git", format!("huma:v1:remote:{rem}")),
        (None, None) => match local_path.map(str::trim).filter(|s| !s.is_empty()) {
            Some(lp) => ("dir", format!("huma:v1:dir:{lp}")),
            None => return ProjectId::global(),
        },
    };

    let digest = sha256_hex(seed.as_bytes());
    ProjectId::new_unchecked(format!("{prefix}-{}", &digest[..16]))
}

/// Computes the legacy v1 project fingerprint (`<slug>-<12hex>` or `_global`), useful for
/// v1 -> v2 migration verification and equivalence checks.
pub fn compute_v1_project_fingerprint(
    name: &str,
    git_root_commit: Option<&str>,
    git_remote_url: Option<&str>,
    local_path: Option<&str>,
) -> String {
    let normalized_remote = normalize_git_remote_url(git_remote_url);
    let root_commit = git_root_commit
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let seed = match (root_commit, normalized_remote.as_deref()) {
        (Some(rc), Some(rem)) => format!("huma:v1:git:{rc}:{rem}"),
        (Some(rc), None) => format!("huma:v1:root:{rc}"),
        (None, Some(rem)) => format!("huma:v1:remote:{rem}"),
        (None, None) => match local_path.map(str::trim).filter(|s| !s.is_empty()) {
            Some(lp) => format!("huma:v1:dir:{lp}"),
            None => return GLOBAL_PROJECT_ID.to_string(),
        },
    };

    let slug = display_slugify(name, "project", 32);
    let digest = sha256_hex(seed.as_bytes());
    format!("{slug}-{}", &digest[..12])
}

fn run_git_probe(cwd: &str, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

fn effective_home_dir(opts: &ResolveProjectOptions) -> String {
    opts.home_dir
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(default_home_dir_lexical)
        .unwrap_or_else(|| "/".to_string())
}

/// Probes Git metadata for `dir`, strictly guarded against macOS TCC-protected folders
/// (performs ZERO filesystem or `git` syscalls when `dir` is inside a TCC-protected path).
pub fn inspect_git_project(dir: &str, opts: &ResolveProjectOptions) -> Option<GitProjectInfo> {
    let home = effective_home_dir(opts);
    if is_macos_tcc_protected_path_for(dir, Some(&home), opts.is_macos) {
        return None;
    }

    let lexical_dir = normalize_mac_lexical_path(dir, &home);
    if lexical_dir.is_empty() {
        return None;
    }
    if is_tcc_protected_or_symlink_for(Path::new(&lexical_dir), &home, opts.is_macos) {
        return None;
    }

    if !Path::new(&lexical_dir).exists() {
        return None;
    }

    let repo_root_raw = run_git_probe(&lexical_dir, &["rev-parse", "--show-toplevel"])?;
    if is_macos_tcc_protected_path_for(&repo_root_raw, Some(&home), opts.is_macos) {
        return None;
    }

    let repo_root = match std::fs::canonicalize(&repo_root_raw) {
        Ok(canon) => {
            let s = canon.to_string_lossy().into_owned();
            if is_macos_tcc_protected_path_for(&s, Some(&home), opts.is_macos) {
                return None;
            }
            s
        }
        Err(_) => repo_root_raw,
    };

    // Root commit(s): sorted so multi-root repos remain deterministic
    let root_commit = run_git_probe(&repo_root, &["rev-list", "--max-parents=0", "HEAD"]).and_then(
        |raw| {
            let mut roots: Vec<&str> = raw.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
            roots.sort();
            roots.first().map(|s| (*s).to_string())
        },
    );

    // Prefer "origin", fallback to alphabetically first remote
    let mut raw_remote_url = run_git_probe(&repo_root, &["remote", "get-url", "origin"]);
    if raw_remote_url.is_none() {
        if let Some(remotes_raw) = run_git_probe(&repo_root, &["remote"]) {
            let mut remotes: Vec<&str> = remotes_raw
                .lines()
                .map(str::trim)
                .filter(|r| !r.is_empty())
                .collect();
            remotes.sort();
            if let Some(first) = remotes.first() {
                raw_remote_url = run_git_probe(&repo_root, &["remote", "get-url", first]);
            }
        }
    }

    let head_commit_sha = run_git_probe(&repo_root, &["rev-parse", "HEAD"]);
    let branch = run_git_probe(&repo_root, &["symbolic-ref", "--short", "HEAD"]);
    let normalized_remote_url = normalize_git_remote_url(raw_remote_url.as_deref());

    Some(GitProjectInfo {
        repo_root,
        root_commit,
        raw_remote_url,
        normalized_remote_url,
        head_commit_sha,
        branch,
    })
}

fn global_identity() -> ProjectIdentity {
    ProjectIdentity {
        project_id: ProjectId::global(),
        name: "Global Sessions".to_string(),
        kind: ProjectKind::Global,
        root_path: None,
        git_root_commit: None,
        git_remote_url: None,
        raw_git_remote_url: None,
        code_commit_sha: None,
        code_branch: None,
    }
}

/// Resolves the canonical v2 [`ProjectIdentity`] for `cwd` using ambient host settings.
///
/// Strictly guarded by [`crate::tcc::is_macos_tcc_protected_path`] — performs **ZERO** filesystem
/// or `git` syscalls inside macOS TCC-protected folders (`~/Desktop`, `~/Documents`,
/// `~/Downloads`, `~/Library/Mobile Documents`).
pub fn resolve_project_identity(cwd: Option<&str>) -> ProjectIdentity {
    resolve_project_identity_with_options(cwd, &ResolveProjectOptions::default())
}

/// Resolves the canonical v2 [`ProjectIdentity`] with explicit platform/home overrides.
pub fn resolve_project_identity_with_options(
    cwd: Option<&str>,
    opts: &ResolveProjectOptions,
) -> ProjectIdentity {
    let Some(raw_cwd) = cwd.map(str::trim).filter(|s| !s.is_empty()) else {
        return global_identity();
    };

    let home = effective_home_dir(opts);
    let lexical_cwd = normalize_mac_lexical_path(raw_cwd, &home);
    if lexical_cwd.is_empty() {
        return global_identity();
    }

    // macOS TCC guard (pure lexical, ZERO syscalls):
    // NEVER call exists(), canonicalize(), or `git -C` on Desktop/Documents/Downloads/iCloud!
    if is_macos_tcc_protected_path_for(&lexical_cwd, Some(&home), opts.is_macos) {
        let name = extract_project_name(None, Some(&lexical_cwd));
        let project_id = compute_project_id(None, None, Some(&lexical_cwd));
        return ProjectIdentity {
            project_id,
            name,
            kind: ProjectKind::Directory,
            root_path: Some(lexical_cwd),
            git_root_commit: None,
            git_remote_url: None,
            raw_git_remote_url: None,
            code_commit_sha: None,
            code_branch: None,
        };
    }

    // Incremental symlink safety check before any canonicalize/git call
    if is_tcc_protected_or_symlink_for(Path::new(&lexical_cwd), &home, opts.is_macos) {
        let name = extract_project_name(None, Some(&lexical_cwd));
        let project_id = compute_project_id(None, None, Some(&lexical_cwd));
        return ProjectIdentity {
            project_id,
            name,
            kind: ProjectKind::Directory,
            root_path: Some(lexical_cwd),
            git_root_commit: None,
            git_remote_url: None,
            raw_git_remote_url: None,
            code_commit_sha: None,
            code_branch: None,
        };
    }

    let resolved_cwd = match std::fs::canonicalize(&lexical_cwd) {
        Ok(canon) => canon.to_string_lossy().into_owned(),
        Err(_) => lexical_cwd.clone(),
    };

    // Re-check after canonicalization
    if is_macos_tcc_protected_path_for(&resolved_cwd, Some(&home), opts.is_macos) {
        let name = extract_project_name(None, Some(&resolved_cwd));
        let project_id = compute_project_id(None, None, Some(&resolved_cwd));
        return ProjectIdentity {
            project_id,
            name,
            kind: ProjectKind::Directory,
            root_path: Some(resolved_cwd),
            git_root_commit: None,
            git_remote_url: None,
            raw_git_remote_url: None,
            code_commit_sha: None,
            code_branch: None,
        };
    }

    if let Some(git_info) = inspect_git_project(&resolved_cwd, opts) {
        let name = extract_project_name(
            git_info.normalized_remote_url.as_deref(),
            Some(&git_info.repo_root),
        );
        let project_id = compute_project_id(
            git_info.root_commit.as_deref(),
            git_info.raw_remote_url.as_deref(),
            Some(&git_info.repo_root),
        );
        return ProjectIdentity {
            project_id,
            name,
            kind: ProjectKind::Git,
            root_path: Some(git_info.repo_root),
            git_root_commit: git_info.root_commit,
            git_remote_url: git_info.normalized_remote_url,
            raw_git_remote_url: git_info.raw_remote_url,
            code_commit_sha: git_info.head_commit_sha,
            code_branch: git_info.branch,
        };
    }

    // Treat home directory or filesystem root without git as _global
    let resolved_home = match std::fs::canonicalize(&home) {
        Ok(canon) => canon.to_string_lossy().into_owned(),
        Err(_) => normalize_mac_lexical_path(&home, &home),
    };
    if resolved_cwd == resolved_home || resolved_cwd == "/" {
        return global_identity();
    }

    let name = extract_project_name(None, Some(&resolved_cwd));
    let project_id = compute_project_id(None, None, Some(&resolved_cwd));
    ProjectIdentity {
        project_id,
        name,
        kind: ProjectKind::Directory,
        root_path: Some(resolved_cwd),
        git_root_commit: None,
        git_remote_url: None,
        raw_git_remote_url: None,
        code_commit_sha: None,
        code_branch: None,
    }
}

/// Resolves a deterministic virtual [`ProjectIdentity`] from a harness-native logical project
/// (such as Antigravity / `agy-cli` `project_id` + display name) when filesystem-based
/// resolution yields `_global`.
///
/// Reuses the canonical `dir-<16hex>` ID format and [`ProjectKind::Directory`] with
/// `root_path: None` so zero database schema migrations or sync protocol changes are needed.
pub fn resolve_harness_logical_project_identity(
    harness_namespace: &str,
    harness_project_id: &str,
    project_name: Option<&str>,
) -> ProjectIdentity {
    let ns = harness_namespace.trim().to_ascii_lowercase();
    let pid = harness_project_id.trim();
    if ns.is_empty() || pid.is_empty() || pid == "outside-of-project" {
        return global_identity();
    }

    let seed = format!("huma:v1:harness-project:{ns}:{pid}");
    let digest = sha256_hex(seed.as_bytes());
    let project_id = ProjectId::new_unchecked(format!("dir-{}", &digest[..16]));

    let display_name = project_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(|| {
            if pid == "default-cli-project" {
                "CLI Project".to_string()
            } else {
                let short: String = pid.chars().take(12).collect();
                format!("Project {short}")
            }
        });

    ProjectIdentity {
        project_id,
        name: display_name,
        kind: ProjectKind::Directory,
        root_path: None,
        git_root_commit: None,
        git_remote_url: None,
        raw_git_remote_url: None,
        code_commit_sha: None,
        code_branch: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn run_git(cwd: &Path, args: &[&str]) {
        let output = Command::new("git")
            .arg("-C")
            .arg(cwd)
            .args(args)
            .output()
            .expect("git command should execute");
        assert!(
            output.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn normalizes_git_remote_urls_with_v1_parity() {
        assert_eq!(
            normalize_git_remote_url(Some("git@github.com:Acme/HUMA.git")).as_deref(),
            Some("github.com/acme/huma")
        );
        assert_eq!(
            normalize_git_remote_url(Some("https://github.com/Acme/HUMA.git/")).as_deref(),
            Some("github.com/acme/huma")
        );
        assert_eq!(
            normalize_git_remote_url(Some("https://token123@github.com/Acme/HUMA")).as_deref(),
            Some("github.com/acme/huma")
        );
        assert_eq!(
            normalize_git_remote_url(Some("ssh://git@gitlab.com:22/Group/Sub/Repo.git")).as_deref(),
            Some("gitlab.com/group/sub/repo")
        );
        assert_eq!(
            normalize_git_remote_url(Some("ssh://git@git.example.com:2222/Team/App.git"))
                .as_deref(),
            Some("git.example.com:2222/team/app")
        );
        assert_eq!(
            normalize_git_remote_url(Some("file:///srv/git/huma.git")).as_deref(),
            Some("file:///srv/git/huma")
        );
        assert_eq!(normalize_git_remote_url(Some("")), None);
        assert_eq!(normalize_git_remote_url(None), None);
    }

    #[test]
    fn compute_project_id_produces_stable_git_dir_and_global_formats() {
        let root_commit = "1111111111111111111111111111111111111111";
        let id_ssh = compute_project_id(
            Some(root_commit),
            Some("git@github.com:Jonty/huma.git"),
            None,
        );
        let id_https = compute_project_id(
            Some(root_commit),
            Some("https://github.com/jonty/huma"),
            None,
        );
        let id_fork = compute_project_id(
            Some(root_commit),
            Some("https://github.com/other/huma.git"),
            None,
        );

        assert_eq!(id_ssh, id_https);
        assert_ne!(id_ssh, id_fork);
        assert!(id_ssh.as_str().starts_with("git-"));
        assert_eq!(id_ssh.as_str().len(), 4 + 16);

        let dir_id = compute_project_id(None, None, Some("/tmp/my-app"));
        assert!(dir_id.as_str().starts_with("dir-"));
        assert_eq!(dir_id.as_str().len(), 4 + 16);

        let global_id = compute_project_id(None, None, None);
        assert_eq!(global_id.as_str(), "_global");
        assert!(global_id.is_global());
    }

    #[test]
    fn resolves_identical_project_id_across_two_clones_with_ssh_vs_https() {
        let tmp = tempfile::tempdir().unwrap();
        let origin_bare = tmp.path().join("origin.git");
        let repo_a = tmp.path().join("workspace-a");
        let repo_b = tmp.path().join("completely-different-name");
        fs::create_dir_all(&origin_bare).unwrap();
        fs::create_dir_all(&repo_a).unwrap();

        run_git(&origin_bare, &["init", "--bare", "-b", "main"]);
        run_git(&repo_a, &["init", "-b", "main"]);
        run_git(&repo_a, &["config", "user.name", "Alice"]);
        run_git(&repo_a, &["config", "user.email", "alice@example.com"]);
        fs::write(repo_a.join("README.md"), "# Demo\n").unwrap();
        run_git(&repo_a, &["add", "."]);
        run_git(&repo_a, &["commit", "-m", "init"]);
        run_git(
            &repo_a,
            &["remote", "add", "origin", &origin_bare.to_string_lossy()],
        );
        run_git(&repo_a, &["push", "-u", "origin", "main"]);

        run_git(
            tmp.path(),
            &[
                "clone",
                &origin_bare.to_string_lossy(),
                &repo_b.to_string_lossy(),
            ],
        );

        run_git(
            &repo_a,
            &["remote", "set-url", "origin", "git@github.com:jonty/demo-app.git"],
        );
        run_git(
            &repo_b,
            &[
                "remote",
                "set-url",
                "origin",
                "https://github.com/Jonty/demo-app.git",
            ],
        );

        let nested = repo_b.join("src").join("nested");
        fs::create_dir_all(&nested).unwrap();

        let opts = ResolveProjectOptions {
            home_dir: Some(tmp.path().join("fake-home").to_string_lossy().into_owned()),
            is_macos: true,
        };
        let id_a = resolve_project_identity_with_options(Some(&repo_a.to_string_lossy()), &opts);
        let id_b = resolve_project_identity_with_options(Some(&nested.to_string_lossy()), &opts);

        assert_eq!(id_a.kind, ProjectKind::Git);
        assert_eq!(id_b.kind, ProjectKind::Git);
        assert_eq!(id_a.project_id, id_b.project_id);
        assert!(id_a.project_id.as_str().starts_with("git-"));
        assert_eq!(id_a.name, "demo-app");
        assert_eq!(id_a.git_remote_url.as_deref(), Some("github.com/jonty/demo-app"));
        assert_eq!(id_a.code_branch.as_deref(), Some("main"));
        assert!(id_a.code_commit_sha.is_some());
    }

    #[test]
    fn tcc_protected_git_repo_is_never_probed_on_macos() {
        let tmp = tempfile::tempdir().unwrap();
        let fake_home = tmp.path().join("home");
        let docs_repo = fake_home.join("Documents").join("Codex").join("secret-repo");
        fs::create_dir_all(&docs_repo).unwrap();

        run_git(&docs_repo, &["init", "-b", "main"]);
        run_git(&docs_repo, &["config", "user.name", "Alice"]);
        run_git(&docs_repo, &["config", "user.email", "alice@example.com"]);
        fs::write(docs_repo.join("README.md"), "# Secret\n").unwrap();
        run_git(&docs_repo, &["add", "."]);
        run_git(&docs_repo, &["commit", "-m", "initial"]);

        let mac_opts = ResolveProjectOptions {
            home_dir: Some(fake_home.to_string_lossy().into_owned()),
            is_macos: true,
        };
        assert!(inspect_git_project(&docs_repo.to_string_lossy(), &mac_opts).is_none());

        let mac_id =
            resolve_project_identity_with_options(Some(&docs_repo.to_string_lossy()), &mac_opts);
        assert_eq!(mac_id.kind, ProjectKind::Directory);
        assert!(mac_id.project_id.as_str().starts_with("dir-"));
        assert_eq!(mac_id.name, "secret-repo");
        assert!(mac_id.git_root_commit.is_none());
        assert!(mac_id.git_remote_url.is_none());

        // Same directory on Linux resolves as Git
        let linux_opts = ResolveProjectOptions {
            home_dir: Some(fake_home.to_string_lossy().into_owned()),
            is_macos: false,
        };
        let linux_id =
            resolve_project_identity_with_options(Some(&docs_repo.to_string_lossy()), &linux_opts);
        assert_eq!(linux_id.kind, ProjectKind::Git);
        assert!(linux_id.project_id.as_str().starts_with("git-"));
        assert!(linux_id.git_root_commit.is_some());
    }

    #[test]
    fn resolves_plain_dir_and_global_identities() {
        let tmp = tempfile::tempdir().unwrap();
        let plain = tmp.path().join("plain-workspace");
        fs::create_dir_all(&plain).unwrap();

        let opts = ResolveProjectOptions {
            home_dir: Some(tmp.path().join("home").to_string_lossy().into_owned()),
            is_macos: false,
        };
        let dir_id = resolve_project_identity_with_options(Some(&plain.to_string_lossy()), &opts);
        assert_eq!(dir_id.kind, ProjectKind::Directory);
        assert!(dir_id.project_id.as_str().starts_with("dir-"));

        let global_id = resolve_project_identity_with_options(None, &opts);
        assert_eq!(global_id.kind, ProjectKind::Global);
        assert_eq!(global_id.project_id.as_str(), "_global");

        // Home directory without git also resolves to _global
        let home_dir = tmp.path().join("home");
        fs::create_dir_all(&home_dir).unwrap();
        let home_id =
            resolve_project_identity_with_options(Some(&home_dir.to_string_lossy()), &opts);
        assert_eq!(home_id.kind, ProjectKind::Global);
        assert_eq!(home_id.project_id.as_str(), "_global");

        // Legacy v1 fingerprint parity helper
        let v1_fp = compute_v1_project_fingerprint(
            "huma",
            Some("1111111111111111111111111111111111111111"),
            Some("git@github.com:Jonty/huma.git"),
            None,
        );
        assert!(v1_fp.starts_with("huma-"));
        assert_eq!(v1_fp.len(), 5 + 12);
    }

    #[test]
    fn strip_git_suffix_handles_multibyte_utf8_paths_without_panicking() {
        // `s.len() - 4` lands mid-character inside 3-byte CJK `'项'` / 4-byte emoji `'🦀'`.
        assert_eq!(strip_git_suffix_ci("/Users/jonty/项目"), "/Users/jonty/项目");
        assert_eq!(strip_git_suffix_ci("a中文"), "a中文");
        assert_eq!(strip_git_suffix_ci("a🦀"), "a🦀");
        assert_eq!(strip_git_suffix_ci("/Users/jonty/项目.git"), "/Users/jonty/项目");
        assert_eq!(strip_git_suffix_ci("/Users/jonty/项目.GIT"), "/Users/jonty/项目");
        assert_eq!(
            normalize_git_remote_url(Some("/Users/jonty/项目")),
            Some("local:/Users/jonty/项目".to_string())
        );
        assert_eq!(
            normalize_git_remote_url(Some("file:///Users/jonty/项目.GIT")),
            Some("file:///Users/jonty/项目".to_string())
        );
        assert_eq!(
            normalize_git_remote_url(Some("git@github.com:org/项目")),
            Some("github.com/org/项目".to_string())
        );
    }

    #[test]
    fn resolves_harness_logical_project_identity_deterministically() {
        let a = resolve_harness_logical_project_identity(
            "antigravity",
            "9addc989-00e7-499a-9c9f-8798d9935749",
            Some("家服务器相关"),
        );
        let b = resolve_harness_logical_project_identity(
            "Antigravity",
            "9addc989-00e7-499a-9c9f-8798d9935749",
            Some("家服务器相关"),
        );
        assert_eq!(a.project_id, b.project_id);
        assert!(a.project_id.as_str().starts_with("dir-"));
        assert_eq!(a.name, "家服务器相关");
        assert_eq!(a.kind, ProjectKind::Directory);
        assert_eq!(a.root_path, None);

        let cli_default =
            resolve_harness_logical_project_identity("antigravity", "default-cli-project", None);
        assert_eq!(cli_default.name, "CLI Project");
        assert!(!cli_default.project_id.is_global());

        let outside = resolve_harness_logical_project_identity(
            "antigravity",
            "outside-of-project",
            Some("ignored"),
        );
        assert!(outside.project_id.is_global());
    }
}
