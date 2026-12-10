use std::fs;
use std::path::{Path, PathBuf};

use clap::{Command, CommandFactory};
use so::cli::Cli;

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| panic!("CARGO_MANIFEST_DIR has no workspace parent"))
        .to_path_buf()
}

fn collect_doc_files(root: &Path) -> Vec<(String, PathBuf)> {
    let mut files = vec![("README.md".to_string(), root.join("README.md"))];
    let guide_dir = root.join("docs/guide");
    let entries = fs::read_dir(&guide_dir)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", guide_dir.display()));
    let mut guide_files = Vec::new();
    for entry in entries {
        let entry = entry.unwrap_or_else(|e| panic!("failed to read dir entry: {e}"));
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("md") {
            let name = entry.file_name().to_string_lossy().into_owned();
            guide_files.push((format!("docs/guide/{name}"), path));
        }
    }
    guide_files.sort_by(|a, b| a.0.cmp(&b.0));
    files.extend(guide_files);
    files
}

fn is_shell_fence(trimmed: &str) -> bool {
    let Some(rest) = trimmed.strip_prefix("```") else {
        return false;
    };
    let Some(lang) = rest.split_whitespace().next() else {
        return false;
    };
    matches!(lang, "sh" | "bash" | "shell" | "console")
}

fn find_subcommand<'a>(cmd: &'a Command, name: &str) -> Option<&'a Command> {
    cmd.get_subcommands()
        .find(|sub| sub.get_name() == name || sub.get_all_aliases().any(|alias| alias == name))
}

fn is_root_flag(cmd: &Command, token: &str) -> bool {
    if matches!(token, "--help" | "-h" | "--version" | "-V") {
        return true;
    }
    if let Some(long) = token.strip_prefix("--") {
        let long_name = long.split('=').next().unwrap_or(long);
        return cmd
            .get_arguments()
            .any(|arg| arg.get_long() == Some(long_name));
    }
    if let Some(short_str) = token.strip_prefix('-') {
        let mut chars = short_str.chars();
        if let Some(ch) = chars.next()
            && chars.next().is_none()
        {
            return cmd.get_arguments().any(|arg| arg.get_short() == Some(ch));
        }
    }
    false
}

fn is_flag_or_arg(token: &str) -> bool {
    token.starts_with('-')
        || token.starts_with('<')
        || token.starts_with('[')
        || token.starts_with('"')
        || token.starts_with('\'')
}

fn strip_inline_comment<'a>(tokens: &'a [&'a str]) -> &'a [&'a str] {
    if let Some(pos) = tokens.iter().position(|t| t.starts_with('#')) {
        &tokens[..pos]
    } else {
        tokens
    }
}

fn check_so_line(root_cmd: &Command, rest: &str) -> std::result::Result<(), String> {
    let raw_tokens: Vec<&str> = rest.split_whitespace().collect();
    let tokens = strip_inline_comment(&raw_tokens);
    let Some(&first) = tokens.first() else {
        return Ok(());
    };

    if first.starts_with('-') {
        if is_root_flag(root_cmd, first) {
            return Ok(());
        }
        return Err(format!("unknown top-level flag `{first}` on `so`"));
    }

    let Some(sub1) = find_subcommand(root_cmd, first) else {
        return Err(format!("unknown subcommand `{first}`"));
    };

    if sub1.has_subcommands()
        && sub1.get_positionals().next().is_none()
        && let Some(&second) = tokens.get(1)
        && !is_flag_or_arg(second)
        && find_subcommand(sub1, second).is_none()
    {
        return Err(format!(
            "unknown subcommand `{second}` under `so {}`",
            sub1.get_name()
        ));
    }

    Ok(())
}

#[test]
fn doc_cli_commands_resolve_in_clap() {
    let root_cmd = Cli::command();
    let root = workspace_root();
    let files = collect_doc_files(&root);
    let mut failures = Vec::new();
    let mut checked = 0usize;

    for (rel_path, abs_path) in files {
        let content = fs::read_to_string(&abs_path)
            .unwrap_or_else(|e| panic!("failed to read {rel_path}: {e}"));

        let mut in_block = false;
        let mut fence_line = 0usize;

        for (idx, line) in content.lines().enumerate() {
            let line_no = idx + 1;
            let trimmed = line.trim_start();
            if !in_block {
                if is_shell_fence(trimmed) {
                    in_block = true;
                    fence_line = line_no;
                }
            } else if trimmed.starts_with("```") {
                in_block = false;
            } else {
                let after_prompt = trimmed
                    .strip_prefix("$ ")
                    .map(str::trim_start)
                    .unwrap_or(trimmed);
                if let Some(rest) = after_prompt.strip_prefix("so ") {
                    checked += 1;
                    if let Err(reason) = check_so_line(&root_cmd, rest) {
                        failures.push(format!("{rel_path}:{line_no}: {reason}"));
                    }
                }
            }
        }

        if in_block {
            failures.push(format!("{rel_path}:{fence_line}: unclosed shell fence"));
        }
    }

    assert!(
        checked > 0,
        "expected at least one `so ...` CLI doc example"
    );
    assert!(
        failures.is_empty(),
        "CLI doc drift ({} failure(s)):\n{}",
        failures.len(),
        failures.join("\n")
    );
}
