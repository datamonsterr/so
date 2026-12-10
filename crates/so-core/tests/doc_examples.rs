use std::fs;
use std::path::{Path, PathBuf};

use so_core::Config;

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| panic!("CARGO_MANIFEST_DIR has no workspace parent"))
        .to_path_buf()
}

fn collect_doc_files(root: &Path) -> Vec<(String, PathBuf)> {
    let mut files = Vec::new();
    let guide_dir = root.join("docs/guide");
    let entries = fs::read_dir(&guide_dir)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", guide_dir.display()));
    for entry in entries {
        let entry = entry.unwrap_or_else(|e| panic!("failed to read dir entry: {e}"));
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("md") {
            let name = entry.file_name().to_string_lossy().into_owned();
            files.push((format!("docs/guide/{name}"), path));
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    files.push(("SPEC.md".to_string(), root.join("SPEC.md")));
    files
}

fn parse_toml_fence(trimmed: &str) -> Option<&str> {
    let rest = trimmed.strip_prefix("```toml")?;
    if rest.is_empty() || rest.starts_with(char::is_whitespace) {
        Some(rest)
    } else {
        None
    }
}

#[test]
fn doc_toml_examples_parse_as_config() {
    let root = workspace_root();
    let files = collect_doc_files(&root);
    let mut failures = Vec::new();
    let mut checked = 0usize;

    for (rel_path, abs_path) in files {
        let content = fs::read_to_string(&abs_path)
            .unwrap_or_else(|e| panic!("failed to read {rel_path}: {e}"));

        let mut in_block = false;
        let mut skip_block = false;
        let mut fence_line = 0usize;
        let mut block = String::new();

        for (idx, line) in content.lines().enumerate() {
            let line_no = idx + 1;
            let trimmed = line.trim_start();
            if !in_block {
                if let Some(info) = parse_toml_fence(trimmed) {
                    in_block = true;
                    skip_block = info.split_whitespace().any(|w| w == "not-config");
                    fence_line = line_no;
                    block.clear();
                }
            } else if trimmed.starts_with("```") {
                in_block = false;
                if !skip_block {
                    checked += 1;
                    let label = format!("{rel_path}:{fence_line}");
                    if let Err(err) = Config::parse(&block, Path::new(&label)) {
                        failures.push(format!("{rel_path}:{fence_line}: {err}"));
                    }
                }
            } else if !skip_block {
                block.push_str(line);
                block.push('\n');
            }
        }

        if in_block {
            failures.push(format!("{rel_path}:{fence_line}: unclosed ```toml fence"));
        }
    }

    assert!(checked > 0, "expected at least one config.toml doc example");
    assert!(
        failures.is_empty(),
        "config.toml doc drift ({} failure(s)):\n{}",
        failures.len(),
        failures.join("\n")
    );
}
