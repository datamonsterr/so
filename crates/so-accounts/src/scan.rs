//! Detects existing credential homes for `account import --scan` (SPEC 5.4, 19.2).

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;
use so_core::{AccountFile, Harness, Paths};

use crate::env::resolve_binary;
use crate::error::Result;
use crate::host::{HostEnv, same_path};
use crate::signin::{SignIn, sign_in_state};

const ORCA_CODEX: &str = ".config/orca/codex-accounts";
const ORCA_CLAUDE: &str = ".config/orca/claude-profiles";
const OPENAI_AUTH: &str = "https://api.openai.com/auth";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportCandidate {
    pub name: String,
    pub harness: Harness,
    pub home: PathBuf,
}

/// An existing SO account with a matching identity at a different Orca home.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanDuplicate {
    pub name: String,
    pub harness: Harness,
    pub current_home: PathBuf,
    pub orca_home: PathBuf,
}

/// Maps an old agent-farm account name to the SO account using its credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyAccount {
    pub legacy_name: String,
    pub name: String,
}

#[derive(Debug, Default)]
pub struct ScanReport {
    pub candidates: Vec<ImportCandidate>,
    pub duplicates: Vec<ScanDuplicate>,
    /// Used by migration to associate cooldowns and wrappers with the discovered homes.
    pub legacy_accounts: Vec<LegacyAccount>,
}

#[derive(Clone, Default)]
struct Identity {
    provider_id: Option<String>,
    email: Option<String>,
}

impl Identity {
    fn matches(&self, other: &Self) -> bool {
        match (&self.provider_id, &other.provider_id) {
            (Some(a), Some(b)) => a == b,
            (None, None) => self.email.is_some() && self.email == other.email,
            _ => false,
        }
    }
}

struct CredentialHome {
    harness: Harness,
    path: PathBuf,
    canonical: PathBuf,
    identity: Identity,
    free: bool,
}

impl CredentialHome {
    fn new(harness: Harness, path: PathBuf) -> Self {
        let (identity, free) = match harness {
            Harness::Codex => {
                let auth = read_json(&path.join("auth.json"));
                let tokens = &auth["tokens"];
                let claims = tokens["id_token"]
                    .as_str()
                    .and_then(jwt_payload)
                    .unwrap_or_default();
                let openai = &claims[OPENAI_AUTH];
                (
                    Identity {
                        provider_id: nonempty(&tokens["account_id"])
                            .or_else(|| nonempty(&openai["chatgpt_account_id"]))
                            .map(str::to_owned),
                        email: email(&claims["email"]),
                    },
                    is_free(&openai["chatgpt_plan_type"]),
                )
            }
            Harness::Claude => {
                let profile = read_json(&path.join(".claude.json"));
                let oauth = &profile["oauthAccount"];
                (
                    Identity {
                        provider_id: nonempty(&oauth["organizationUuid"]).map(str::to_owned),
                        email: email(&oauth["emailAddress"]),
                    },
                    false,
                )
            }
            _ => (Identity::default(), false),
        };
        let canonical = path.canonicalize().unwrap_or_else(|_| path.clone());
        Self {
            harness,
            path,
            canonical,
            identity,
            free,
        }
    }

    fn same_identity(&self, other: &Self) -> bool {
        self.harness == other.harness && self.identity.matches(&other.identity)
    }

    fn matches(&self, other: &Self) -> bool {
        self.canonical == other.canonical || self.same_identity(other)
    }
}

struct Discovered {
    home: CredentialHome,
    legacy_name: Option<String>,
    eligible: bool,
}

struct ExistingAccount {
    name: String,
    home: CredentialHome,
    managed: bool,
}

fn nonempty(value: &Value) -> Option<&str> {
    value.as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn email(value: &Value) -> Option<String> {
    nonempty(value).map(str::to_lowercase)
}

fn is_free(value: &Value) -> bool {
    nonempty(value).is_some_and(|plan| plan.eq_ignore_ascii_case("free"))
}

fn read_json(path: &Path) -> Value {
    if !path.is_file() {
        return Value::Null;
    }
    std::fs::File::open(path)
        .ok()
        .and_then(|file| serde_json::from_reader(std::io::BufReader::new(file)).ok())
        .unwrap_or_default()
}

/// Decodes the unpadded base64url payload for local identity hints.
fn jwt_payload(token: &str) -> Option<Value> {
    let (_, rest) = token.split_once('.')?;
    let (payload, signature) = rest.split_once('.')?;
    if signature.contains('.') {
        return None;
    }
    let mut decoded = Vec::with_capacity(payload.len() / 4 * 3 + 2);
    let mut pending = 0u16;
    let mut bits = 0;
    for byte in payload.bytes() {
        let digit = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        pending = (pending << 6) | u16::from(digit);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            decoded.push((pending >> bits) as u8);
            pending &= (1 << bits) - 1;
        }
    }
    if bits == 6 || pending != 0 {
        return None;
    }
    serde_json::from_slice(&decoded).ok()
}

/// Sign-in evidence comes from the harness's usual auth file or Claude usage history.
fn signed_in(harness: Harness, home: &Path, host: &HostEnv) -> bool {
    let Ok(acct) = AccountFile::new(
        "scan-account",
        harness,
        &home.to_string_lossy(),
        harness.as_str(),
    ) else {
        return false;
    };
    match sign_in_state(&acct, host) {
        Ok(SignIn::SignedIn) => true,
        Ok(SignIn::Unknown) => home.join("projects").is_dir(),
        _ => false,
    }
}

fn managed_home(host: &HostEnv, root: &str, id: &str) -> Option<PathBuf> {
    // Comparing the full spelling rejects separators and normalized forms such as `id/.`.
    (Path::new(id).file_name()? == OsStr::new(id) && !id.contains('\0'))
        .then(|| host.home.join(root).join(id).join("home"))
}

fn codex_rate_plan<'a>(result: &'a Value, id: &str) -> Option<&'a str> {
    let limits = &result["rateLimits"];
    let inactive = limits["inactiveCodexAccounts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["accountId"].as_str() == Some(id))
        .find_map(|entry| nonempty(&entry["rateLimits"]["planType"]));
    inactive.or_else(|| {
        let active = &limits["codex"];
        let reader = &active["usageMetadata"]["readingAccount"]["accountId"];
        if reader.as_str() == Some(id) || result["codex"]["activeAccountId"].as_str() == Some(id) {
            nonempty(&active["planType"])
        } else {
            None
        }
    })
}

/// A successful envelope is authoritative even when it contains no accounts.
fn orca_cli(host: &HostEnv) -> Option<Vec<CredentialHome>> {
    let path = host.path_var.as_deref()?;
    let binary = resolve_binary("orca-ide", Some(path)).ok()?;
    let output = Command::new(binary)
        .args(["account", "list", "--json"])
        .env("HOME", &host.home)
        .env("PATH", path)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let envelope: Value = serde_json::from_slice(&output.stdout).ok()?;
    if envelope["ok"].as_bool() != Some(true) {
        return None;
    }
    let result = &envelope["result"];
    let codex = result["codex"]["accounts"].as_array()?;
    let claude = result["claude"]["accounts"].as_array()?;
    let mut homes = Vec::new();
    for (harness, root, runtime, provider_id, entries) in [
        (
            Harness::Codex,
            ORCA_CODEX,
            "managedHomeRuntime",
            "providerAccountId",
            codex,
        ),
        (
            Harness::Claude,
            ORCA_CLAUDE,
            "managedAuthRuntime",
            "organizationUuid",
            claude,
        ),
    ] {
        for entry in entries {
            if !entry["wslDistro"].is_null()
                || entry[runtime]
                    .as_str()
                    .is_some_and(|s| s.eq_ignore_ascii_case("wsl"))
            {
                continue;
            }
            let Some(id) = entry["id"].as_str() else {
                continue;
            };
            let path = if harness == Harness::Claude
                && let Some(home) = nonempty(&entry["home"])
            {
                host.expand(home).ok()
            } else {
                managed_home(host, root, id)
            };
            let Some(path) = path else {
                continue;
            };
            let mut home = CredentialHome::new(harness, path);
            home.identity.provider_id = nonempty(&entry[provider_id])
                .map(str::to_owned)
                .or(home.identity.provider_id);
            home.identity.email = email(&entry["email"]).or(home.identity.email);
            if harness == Harness::Codex {
                if let Some(plan) = codex_rate_plan(result, id) {
                    home.free = plan.eq_ignore_ascii_case("free");
                } else if nonempty(&entry["workspaceLabel"])
                    .is_some_and(|label| label.to_ascii_lowercase().contains("(free)"))
                {
                    home.free = true;
                }
            }
            homes.push(home);
        }
    }
    Some(homes)
}

fn orca_filesystem(host: &HostEnv) -> Vec<CredentialHome> {
    let mut homes = Vec::new();
    for (harness, root) in [(Harness::Codex, ORCA_CODEX), (Harness::Claude, ORCA_CLAUDE)] {
        let Ok(entries) = host.home.join(root).read_dir() else {
            continue;
        };
        let mut paths: Vec<_> = entries
            .flatten()
            .map(|entry| entry.path().join("home"))
            .collect();
        paths.sort();
        homes.extend(
            paths
                .into_iter()
                .filter(|home| home.is_dir())
                .map(|home| CredentialHome::new(harness, home)),
        );
    }
    homes
}

/// Numbers N of directory entries named `<prefix><N>`, sorted.
fn numbered(dir: &Path, prefix: &str) -> Vec<(u32, PathBuf)> {
    let Ok(rd) = dir.read_dir() else {
        return Vec::new();
    };
    let mut out: Vec<_> = rd
        .flatten()
        .filter_map(|e| {
            let name = e.file_name();
            let digits = name.to_str()?.strip_prefix(prefix)?;
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            Some((digits.parse().ok()?, e.path()))
        })
        .collect();
    out.sort();
    out
}

fn legacy_homes(host: &HostEnv) -> Vec<Discovered> {
    let home = &host.home;
    let mut out = Vec::new();
    let mut push = |legacy_name: String, harness, path: PathBuf| {
        if path.is_dir() && signed_in(harness, &path, host) {
            out.push(Discovered {
                home: CredentialHome::new(harness, path),
                legacy_name: Some(legacy_name),
                eligible: true,
            });
        }
    };

    let codex = home.join(".codex");
    let numbered_codex = numbered(home, ".codex-acc");
    match numbered_codex.iter().find(|(n, _)| *n == 1) {
        None => push("codex-acc1".into(), Harness::Codex, codex),
        // Keep the numbered spelling of the default home's alias.
        Some((_, p)) if same_path(p, &codex) => {}
        Some(_) => push("codex-default".into(), Harness::Codex, codex),
    }
    for (n, p) in numbered_codex {
        push(format!("codex-acc{n}"), Harness::Codex, p);
    }
    for (n, p) in numbered(&home.join(".agent-farm/profiles"), "agy_worker_") {
        if p.join(".gemini").is_dir() {
            push(format!("agy-acc{n}"), Harness::Agy, p);
        }
    }
    push(
        "opencode-acc1".into(),
        Harness::Opencode,
        home.join(".local/share/opencode"),
    );
    push("claude-acc1".into(), Harness::Claude, home.join(".claude"));
    out
}

fn discover(host: &HostEnv) -> Vec<Discovered> {
    let orca = orca_cli(host).unwrap_or_else(|| orca_filesystem(host));
    let mut homes: Vec<_> = orca
        .into_iter()
        .map(|home| Discovered {
            eligible: !home.free && home.path.is_dir() && signed_in(home.harness, &home.path, host),
            home,
            legacy_name: None,
        })
        .collect();
    let mut legacy = legacy_homes(host);
    legacy.retain(|c| {
        let matches =
            |orca: &CredentialHome| orca.harness == c.home.harness && orca.matches(&c.home);
        // An eligible managed home can carry metadata for the legacy copy even if that
        // copy has a stale free JWT. Otherwise suppress free homes and their local aliases.
        homes.iter().any(|o| o.eligible && matches(&o.home))
            || (!c.home.free && !homes.iter().any(|o| o.home.free && matches(&o.home)))
    });
    homes.extend(legacy);
    homes
}

/// Scans signed-in credential homes, preferring Orca and assigning sequential harness names.
pub fn scan(host: &HostEnv) -> Vec<ImportCandidate> {
    build_report(None, host, Vec::new()).candidates
}

/// Scans for candidate homes which are not linked to SO yet.
pub fn scan_new(paths: &Paths, host: &HostEnv) -> Result<Vec<ImportCandidate>> {
    Ok(scan_new_report(paths, host)?.candidates)
}

/// Finds new candidates and existing SO accounts with a matching Orca identity.
pub fn scan_new_report(paths: &Paths, host: &HostEnv) -> Result<ScanReport> {
    Ok(build_report(Some(paths), host, AccountFile::list(paths)?))
}

fn build_report(paths: Option<&Paths>, host: &HostEnv, accounts: Vec<AccountFile>) -> ScanReport {
    let occupied: HashSet<_> = accounts.iter().map(|a| a.name.as_str()).collect();
    let found = discover(host);
    let existing: Vec<_> = accounts
        .iter()
        .filter_map(|a| {
            let mut home = CredentialHome::new(a.harness, host.expand(&a.home).ok()?);
            let managed = found.iter().find(|c| {
                c.legacy_name.is_none()
                    && c.home.harness == home.harness
                    && c.home.canonical == home.canonical
            });
            if let Some(c) = managed {
                home.identity = c.home.identity.clone();
            }
            Some(ExistingAccount {
                name: a.name.clone(),
                home,
                managed: managed.is_some(),
            })
        })
        .collect();
    let mut seen: Vec<(&CredentialHome, Option<String>)> = Vec::new();
    let mut next_number = HashMap::new();
    let mut report = ScanReport::default();
    for Discovered {
        home, legacy_name, ..
    } in found.iter().filter(|c| c.eligible)
    {
        let mut by_path = existing
            .iter()
            .filter(|o| o.home.canonical == home.canonical);
        let existing_name = by_path
            .clone()
            .find(|o| o.home.harness == home.harness)
            .or_else(|| existing.iter().find(|o| home.same_identity(&o.home)))
            .map(|o| &o.name);

        let name = if let Some((primary, name)) = seen.iter().find(|(o, _)| home.matches(o)) {
            name.as_ref()
                .filter(|_| primary.harness == home.harness)
                .cloned()
        } else {
            if legacy_name.is_none() {
                report.duplicates.extend(
                    existing
                        .iter()
                        .filter(|other| {
                            !other.managed
                                && home.canonical != other.home.canonical
                                && home.same_identity(&other.home)
                        })
                        .map(|other| ScanDuplicate {
                            name: other.name.clone(),
                            harness: home.harness,
                            current_home: other.home.path.clone(),
                            orca_home: home.path.clone(),
                        }),
                );
            }
            let name = if existing_name.is_some() || by_path.next().is_some() {
                existing_name.cloned()
            } else {
                let number = next_number.entry(home.harness).or_insert(1);
                let name = loop {
                    let name = format!("{}-{number}", home.harness);
                    *number += 1;
                    if !occupied.contains(name.as_str())
                        && paths.is_none_or(|p| p.account_file(&name).symlink_metadata().is_err())
                    {
                        break name;
                    }
                };
                report.candidates.push(ImportCandidate {
                    name: name.clone(),
                    harness: home.harness,
                    home: home.path.clone(),
                });
                Some(name)
            };
            seen.push((home, name.clone()));
            name
        };

        if let Some(legacy_name) = legacy_name
            && let Some(name) = existing_name.cloned().or(name)
        {
            report.legacy_accounts.push(LegacyAccount {
                legacy_name: legacy_name.clone(),
                name,
            });
        }
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::host;
    use so_core::Platform;

    fn mk(root: &Path, rel: &str) {
        std::fs::create_dir_all(root.join(rel)).unwrap();
    }

    fn touch(root: &Path, rel: &str) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, "{}").unwrap();
    }

    fn names(c: &[ImportCandidate]) -> Vec<&str> {
        c.iter().map(|c| c.name.as_str()).collect()
    }

    fn scan_at(root: &Path) -> Vec<ImportCandidate> {
        scan(&host(root, Platform::Linux))
    }

    #[test]
    fn mirrors_real_layout_with_symlinked_acc1() {
        let d = tempfile::tempdir().unwrap();
        let r = d.path();
        touch(r, ".codex/auth.json");
        std::os::unix::fs::symlink(r.join(".codex"), r.join(".codex-acc1")).unwrap();
        for n in 2..=5 {
            touch(r, &format!(".codex-acc{n}/auth.json"));
        }
        for n in 1..=2 {
            touch(
                r,
                &format!(".agent-farm/profiles/agy_worker_{n}/.gemini/oauth_creds.json"),
            );
        }
        mk(r, ".agent-farm/profiles/agy_worker_4 SKILL=1 X=/");
        mk(r, ".agent-farm/profiles/agy_worker_9"); // no .gemini
        touch(r, ".local/share/opencode/auth.json");
        mk(r, ".claude/projects");
        let c = scan_at(r);
        assert_eq!(
            names(&c),
            [
                "codex-1",
                "codex-2",
                "codex-3",
                "codex-4",
                "codex-5",
                "agy-1",
                "agy-2",
                "opencode-1",
                "claude-1"
            ]
        );
        assert_eq!(c[0].home, r.join(".codex-acc1"));
        assert_eq!(c[5].home, r.join(".agent-farm/profiles/agy_worker_1"));
    }

    #[test]
    fn claude_home_left_by_install_is_not_an_account() {
        let d = tempfile::tempdir().unwrap();
        mk(d.path(), ".claude");
        assert!(scan_at(d.path()).is_empty());
        mk(d.path(), ".claude/backups");
        mk(d.path(), ".claude/skills/superorchestrator");
        touch(d.path(), ".claude/backups/.claude.json.backup.1");
        std::fs::write(d.path().join(".claude/CLAUDE.md"), "block").unwrap();
        assert!(scan_at(d.path()).is_empty());
    }

    #[test]
    fn claude_home_with_credentials_or_history_is_offered() {
        let d = tempfile::tempdir().unwrap();
        touch(d.path(), ".claude/.credentials.json");
        assert_eq!(names(&scan_at(d.path())), ["claude-1"]);
        // Keyring case: the default home has no file, but a projects dir shows real use.
        let e = tempfile::tempdir().unwrap();
        mk(e.path(), ".claude/projects");
        assert_eq!(names(&scan_at(e.path())), ["claude-1"]);
        assert_eq!(names(&scan(&host(e.path(), Platform::MacOs))), ["claude-1"]);
    }

    #[test]
    fn opencode_home_needs_auth_file() {
        let d = tempfile::tempdir().unwrap();
        mk(d.path(), ".local/share/opencode/log");
        mk(d.path(), ".local/share/opencode/repos");
        assert!(scan_at(d.path()).is_empty());
        touch(d.path(), ".local/share/opencode/auth.json");
        assert_eq!(names(&scan_at(d.path())), ["opencode-1"]);
    }

    #[test]
    fn codex_and_agy_homes_need_auth_files() {
        let d = tempfile::tempdir().unwrap();
        mk(d.path(), ".codex");
        mk(d.path(), ".agent-farm/profiles/agy_worker_1/.gemini");
        assert!(scan_at(d.path()).is_empty());
    }

    #[test]
    fn codex_default_gets_first_available_name() {
        let d = tempfile::tempdir().unwrap();
        touch(d.path(), ".codex/auth.json");
        touch(d.path(), ".codex-acc2/auth.json");
        let c = scan_at(d.path());
        assert_eq!(names(&c), ["codex-1", "codex-2"]);
        assert_eq!(c[0].home, d.path().join(".codex"));
    }

    #[test]
    fn distinct_codex_default_and_acc1_get_sequential_names() {
        let d = tempfile::tempdir().unwrap();
        touch(d.path(), ".codex/auth.json");
        touch(d.path(), ".codex-acc1/auth.json");
        let c = scan_at(d.path());
        assert_eq!(names(&c), ["codex-1", "codex-2"]);
        assert_eq!(c[0].home, d.path().join(".codex"));
    }

    #[test]
    fn scan_new_skips_existing_and_empty_home_is_empty() {
        let d = tempfile::tempdir().unwrap();
        assert!(scan_at(d.path()).is_empty());
        mk(d.path(), ".claude/projects");
        touch(d.path(), ".local/share/opencode/auth.json");
        let paths = Paths::from_dir(d.path().join("cfg"));
        let host = host(d.path(), Platform::Linux);
        AccountFile::new("claude-1", Harness::Claude, "~/.claude", "claude")
            .unwrap()
            .save(&paths)
            .unwrap();
        assert_eq!(names(&scan_new(&paths, &host).unwrap()), ["opencode-1"]);
        // An account under another name already using the home also hides it.
        AccountFile::new(
            "my-oc",
            Harness::Opencode,
            "~/.local/share/opencode",
            "opencode",
        )
        .unwrap()
        .save(&paths)
        .unwrap();
        assert!(scan_new(&paths, &host).unwrap().is_empty());
    }
    const ORCA_CODEX: &str = ".config/orca/codex-accounts";
    const ORCA_CLAUDE: &str = ".config/orca/claude-profiles";
    const JWT_ID: &str = "eyJlbWFpbCI6Imp3dEBleGFtcGxlLnRlc3QiLCJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9hY2NvdW50X2lkIjoiand0LWlkIiwiY2hhdGdwdF9wbGFuX3R5cGUiOiJwbHVzIn19";
    const JWT_FREE: &str =
        "eyJodHRwczovL2FwaS5vcGVuYWkuY29tL2F1dGgiOnsiY2hhdGdwdF9wbGFuX3R5cGUiOiJGckVlIn19";
    const JWT_EMAIL: &str = "eyJlbWFpbCI6ImVtYWlsQGV4YW1wbGUudGVzdCJ9";

    fn write_json(root: &Path, rel: &str, value: serde_json::Value) {
        touch(root, rel);
        std::fs::write(root.join(rel), value.to_string()).unwrap();
    }

    fn codex_jwt(root: &Path, home: &str, payload: &str) {
        write_json(
            root,
            &format!("{home}/auth.json"),
            serde_json::json!({"tokens": {"id_token": format!("header.{payload}.signature")}}),
        );
    }

    fn orca_command(root: &Path, body: &str) {
        let exe = crate::testutil::stub_bin(root, "orca-ide");
        std::fs::write(exe, format!(
            "#!/bin/sh\n[ \"$#\" = 3 ] && [ \"$1\" = account ] && [ \"$2\" = list ] && [ \"$3\" = --json ] || exit 64\n{body}\n"
        )).unwrap();
    }

    fn orca_list(root: &Path, result: serde_json::Value) {
        let response = serde_json::json!({"ok": true, "result": result});
        orca_command(root, &format!("printf '%s' '{response}'"));
    }

    fn homes(candidates: &[ImportCandidate], root: &Path) -> Vec<String> {
        candidates
            .iter()
            .map(|c| c.home.strip_prefix(root).unwrap().display().to_string())
            .collect()
    }

    #[test]
    fn orca_cli_envelope_uses_exact_command_and_skips_wsl_unsigned_and_invalid_ids() {
        use serde_json::json;
        let d = tempfile::tempdir().unwrap();
        let r = d.path();
        for id in [
            "paid",
            "wsl-distro",
            "wsl-runtime",
            "fs-only",
            "nested/id",
            "trailing",
        ] {
            touch(r, &format!("{ORCA_CODEX}/{id}/home/auth.json"));
        }
        for id in ["default", "wsl-distro", "wsl-runtime"] {
            touch(r, &format!("{ORCA_CLAUDE}/{id}/home/.credentials.json"));
        }
        touch(r, "custom-claude/.credentials.json");
        orca_list(
            r,
            json!({
                "codex": {"accounts": [
                    {"id":"paid", "email":"fake@example.test", "providerAccountId":"p1", "workspaceLabel":"Team", "workspaceAccountId":"workspace", "managedHomeRuntime":"native", "wslDistro":null},
                    {"id":"wsl-distro", "wslDistro":"Ubuntu"},
                    {"id":"wsl-runtime", "managedHomeRuntime":"wsl"},
                    {"id":"unsigned"},
                    {"id":"nested/id"},
                    {"id":"trailing/"},
                    {"id":"../codex-accounts/paid"}
                ]},
                "claude": {"accounts": [
                    {"id":"default", "email":"claude@example.test", "organizationUuid":"org1", "organizationName":"Team", "wslDistro":null},
                    {"id":"explicit", "home":r.join("custom-claude")},
                    {"id":"wsl-distro", "wslDistro":"Ubuntu"},
                    {"id":"wsl-runtime", "managedAuthRuntime":"wsl"},
                    {"id":"unsigned"}
                ]}
            }),
        );
        let c = scan_at(r);
        assert_eq!(
            homes(&c, r),
            [
                format!("{ORCA_CODEX}/paid/home"),
                format!("{ORCA_CLAUDE}/default/home"),
                "custom-claude".into(),
            ]
        );
        assert_eq!(names(&c), ["codex-1", "claude-1", "claude-2"]);
    }

    #[test]
    fn orca_falls_back_to_sorted_managed_homes_only_when_cli_is_unavailable_or_invalid() {
        use serde_json::json;
        let d = tempfile::tempdir().unwrap();
        let r = d.path();
        for id in ["z", "a"] {
            touch(r, &format!("{ORCA_CODEX}/{id}/home/auth.json"));
            touch(r, &format!("{ORCA_CLAUDE}/{id}/home/.credentials.json"));
        }
        mk(r, &format!("{ORCA_CODEX}/unsigned/home"));
        mk(r, &format!("{ORCA_CLAUDE}/unsigned/home"));
        codex_jwt(r, &format!("{ORCA_CODEX}/free/home"), JWT_FREE);
        codex_jwt(r, ".codex-acc5", JWT_FREE);
        let expected = [
            format!("{ORCA_CODEX}/a/home"),
            format!("{ORCA_CODEX}/z/home"),
            format!("{ORCA_CLAUDE}/a/home"),
            format!("{ORCA_CLAUDE}/z/home"),
        ];
        assert_eq!(homes(&scan_at(r), r), expected, "missing binary");
        for body in [
            "printf '%s' '{\"ok\":true,\"result\":{\"codex\":{\"accounts\":[]},\"claude\":{\"accounts\":[]}}}'; exit 1",
            "printf '%s' '{not json'",
            "printf '%s' '{\"ok\":false,\"result\":{\"codex\":{\"accounts\":[]},\"claude\":{\"accounts\":[]}}}'",
            "printf '%s' '{\"ok\":true,\"result\":{\"codex\":{\"accounts\":{}},\"claude\":{\"accounts\":[]}}}'",
            "printf '%s' '{\"ok\":true}'",
        ] {
            orca_command(r, body);
            assert_eq!(homes(&scan_at(r), r), expected, "{body}");
        }
        let exe = r.join("bin/orca-ide");
        std::fs::write(exe, "#!/no/such/interpreter\n").unwrap();
        assert_eq!(homes(&scan_at(r), r), expected, "execution failure");
        orca_list(r, json!({"codex":{"accounts":[]},"claude":{"accounts":[]}}));
        assert!(scan_at(r).is_empty(), "valid empty result");
        let mut injected = host(r, Platform::Linux);
        injected.path_var = None;
        assert_eq!(homes(&scan(&injected), r), expected);
    }

    #[test]
    fn orca_codex_rate_limit_plans_take_precedence_over_label_and_jwt_fallbacks() {
        use serde_json::json;
        let d = tempfile::tempdir().unwrap();
        let r = d.path();
        for id in [
            "active", "reader", "inactive", "label", "jwt", "paid", "both",
        ] {
            touch(r, &format!("{ORCA_CODEX}/{id}/home/auth.json"));
        }
        codex_jwt(r, &format!("{ORCA_CODEX}/jwt/home"), JWT_FREE);
        codex_jwt(r, &format!("{ORCA_CODEX}/paid/home"), JWT_FREE);
        orca_list(
            r,
            json!({
                "codex": {"activeAccountId":"active", "accounts":[
                    {"id":"active"},
                    {"id":"reader"},
                    {"id":"inactive"},
                    {"id":"label","workspaceLabel":"Personal (fReE)"},
                    {"id":"jwt"},
                    {"id":"paid","workspaceLabel":"Personal (FREE)"},
                    {"id":"both"}
                ]},
                "claude":{"accounts":[]},
                "rateLimits":{
                    "inactiveCodexAccounts":[
                        {"accountId":"inactive","rateLimits":{"planType":"FrEE"}},
                        {"accountId":"paid","rateLimits":{"planType":"plus"}},
                        {"accountId":"both","rateLimits":{"planType":"plus"}}
                    ],
                    "codex":{"planType":"fRee","usageMetadata":{"readingAccount":{"accountId":"reader"}}}
                }
            }),
        );
        assert_eq!(
            homes(&scan_at(r), r),
            [
                format!("{ORCA_CODEX}/paid/home"),
                format!("{ORCA_CODEX}/both/home"),
            ]
        );
    }

    #[test]
    fn provider_ids_outrank_email_and_orca_wins_over_local_homes() {
        use serde_json::json;
        let d = tempfile::tempdir().unwrap();
        let r = d.path();
        write_json(
            r,
            ".codex/auth.json",
            json!({"tokens":{"account_id":"file-id","id_token":format!("x.{JWT_EMAIL}.x")}}),
        );
        codex_jwt(r, ".codex-acc1", JWT_ID);
        codex_jwt(r, ".codex-acc2", JWT_EMAIL);
        write_json(
            r,
            ".codex-acc3/auth.json",
            json!({"tokens":{"account_id":"different","id_token":format!("x.{JWT_EMAIL}.x")}}),
        );
        codex_jwt(r, ".codex-acc4", "%%%");
        touch(r, ".claude/.credentials.json");
        write_json(
            r,
            ".claude/.claude.json",
            json!({"oauthAccount":{"organizationUuid":"org","emailAddress":"local@example.test"}}),
        );
        for id in ["file", "jwt", "email", "same-email-but-id"] {
            touch(r, &format!("{ORCA_CODEX}/{id}/home/auth.json"));
        }
        touch(r, &format!("{ORCA_CLAUDE}/org/home/.credentials.json"));
        touch(
            r,
            &format!("{ORCA_CLAUDE}/same-email/home/.credentials.json"),
        );
        orca_list(
            r,
            json!({
                "codex":{"accounts":[
                    {"id":"file","providerAccountId":"file-id","email":"other@example.test"},
                    {"id":"jwt","providerAccountId":"jwt-id","email":"different@example.test"},
                    {"id":"email","email":"EMAIL@EXAMPLE.TEST"},
                    {"id":"same-email-but-id","providerAccountId":"yet-another","email":"email@example.test"}
                ]},
                "claude":{"accounts":[
                    {"id":"org","organizationUuid":"org","email":"orca@example.test"},
                    {"id":"same-email","organizationUuid":"different-org","email":"local@example.test"}
                ]}
            }),
        );
        assert_eq!(
            homes(&scan_at(r), r),
            [
                format!("{ORCA_CODEX}/file/home"),
                format!("{ORCA_CODEX}/jwt/home"),
                format!("{ORCA_CODEX}/email/home"),
                format!("{ORCA_CODEX}/same-email-but-id/home"),
                format!("{ORCA_CLAUDE}/org/home"),
                format!("{ORCA_CLAUDE}/same-email/home"),
                ".codex-acc3".into(),
                ".codex-acc4".into(),
            ]
        );

        let paths = Paths::from_dir(r.join("cfg"));
        let matches = [
            ("local-file", Harness::Codex, ".codex", ORCA_CODEX, "file"),
            (
                "local-jwt",
                Harness::Codex,
                ".codex-acc1",
                ORCA_CODEX,
                "jwt",
            ),
            (
                "local-email",
                Harness::Codex,
                ".codex-acc2",
                ORCA_CODEX,
                "email",
            ),
            ("local-org", Harness::Claude, ".claude", ORCA_CLAUDE, "org"),
        ];
        for (name, harness, local, _, _) in matches {
            AccountFile::new(name, harness, &format!("~/{local}"), harness.as_str())
                .unwrap()
                .save(&paths)
                .unwrap();
        }
        let report = scan_new_report(&paths, &host(r, Platform::Linux)).unwrap();
        assert_eq!(
            homes(&report.candidates, r),
            [
                format!("{ORCA_CODEX}/same-email-but-id/home"),
                format!("{ORCA_CLAUDE}/same-email/home"),
                ".codex-acc3".into(),
                ".codex-acc4".into(),
            ]
        );
        assert_eq!(
            report.duplicates,
            matches.map(|(name, harness, local, root, id)| ScanDuplicate {
                name: name.into(),
                harness,
                current_home: r.join(local),
                orca_home: r.join(root).join(id).join("home"),
            })
        );
    }

    #[test]
    fn new_imports_fill_harness_name_gaps_after_deduplication() {
        let d = tempfile::tempdir().unwrap();
        let r = d.path();
        let paths = Paths::from_dir(r.join("cfg"));
        for (harness, stub) in [
            (Harness::Codex, "auth.json"),
            (Harness::Claude, ".credentials.json"),
        ] {
            let h = harness.as_str();
            for n in [1, 3] {
                let name = format!("{h}-{n}");
                AccountFile::new(&name, harness, &format!("~/{name}"), h)
                    .unwrap()
                    .save(&paths)
                    .unwrap();
            }
            let managed = if harness == Harness::Codex {
                ORCA_CODEX
            } else {
                ORCA_CLAUDE
            };
            for id in ["a", "b"] {
                touch(r, &format!("{managed}/{id}/home/{stub}"));
            }
        }
        // A valid TOML path can be occupied by an account for another harness.
        AccountFile::new("codex-2", Harness::Claude, "~/unrelated", "claude")
            .unwrap()
            .save(&paths)
            .unwrap();
        let new = scan_new(&paths, &host(r, Platform::Linux)).unwrap();
        assert_eq!(names(&new), ["codex-4", "codex-5", "claude-2", "claude-4"]);
    }

    #[test]
    fn cli_free_accounts_cannot_reappear_as_local_aliases_or_copies() {
        use serde_json::json;
        let d = tempfile::tempdir().unwrap();
        let r = d.path();
        let free = format!("{ORCA_CODEX}/free/home");
        let paid = format!("{ORCA_CODEX}/paid/home");
        touch(r, &format!("{free}/auth.json"));
        std::os::unix::fs::symlink(r.join(&free), r.join(".codex")).unwrap();
        write_json(
            r,
            ".codex-acc7/auth.json",
            json!({"tokens":{"account_id":"free-provider"}}),
        );
        codex_jwt(r, &paid, JWT_FREE);
        std::os::unix::fs::symlink(r.join(&paid), r.join(".codex-acc8")).unwrap();
        orca_list(
            r,
            json!({
                "codex":{"accounts":[{"id":"free","providerAccountId":"free-provider"},{"id":"paid"}]},
                "claude":{"accounts":[]},
                "rateLimits":{"inactiveCodexAccounts":[
                    {"accountId":"free","rateLimits":{"planType":"free"}},
                    {"accountId":"paid","rateLimits":{"planType":"plus"}}
                ]}
            }),
        );
        assert_eq!(homes(&scan_at(r), r), [paid]);
    }

    #[test]
    fn managed_home_already_in_use_dedupes_by_orca_identity_without_a_hint() {
        use serde_json::json;
        let d = tempfile::tempdir().unwrap();
        let r = d.path();
        let paths = Paths::from_dir(r.join("cfg"));
        let other = format!("{ORCA_CODEX}/other/home");
        let current = format!("{ORCA_CODEX}/current/home");
        touch(r, &format!("{other}/auth.json"));
        touch(r, &format!("{current}/auth.json"));
        std::os::unix::fs::symlink(r.join(&current), r.join("configured-alias")).unwrap();
        AccountFile::new("my-codex", Harness::Codex, "~/configured-alias", "codex")
            .unwrap()
            .save(&paths)
            .unwrap();
        orca_list(
            r,
            json!({
                "codex":{"accounts":[
                    {"id":"other","providerAccountId":"shared"},
                    {"id":"current","providerAccountId":"shared"}
                ]},
                "claude":{"accounts":[]}
            }),
        );
        for auth in [json!({}), json!({"tokens":{"account_id":"shared"}})] {
            write_json(r, &format!("{current}/auth.json"), auth);
            let report = scan_new_report(&paths, &host(r, Platform::Linux)).unwrap();
            assert_eq!((report.candidates, report.duplicates), (vec![], vec![]));
        }
    }
}
