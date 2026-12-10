#!/usr/bin/env python3
"""Unit tests for scripts/ci/check-policy.py."""
from __future__ import annotations

import importlib.util
import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

MODULE_PATH = Path(__file__).resolve().parent / "check-policy.py"
SPEC = importlib.util.spec_from_file_location("check_policy", MODULE_PATH)
assert SPEC and SPEC.loader
check_policy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_policy)


def write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


VALID_WORKFLOW = """\
name: CI
on:
  push:
    branches: [main]
  pull_request:
    paths-ignore:
      - "docs/plans/**"
concurrency:
  group: ci-${{ github.ref }}
  cancel-in-progress: true
jobs:
  lint:
    runs-on: ubuntu-latest
    timeout-minutes: 15
    steps:
      - run: echo ok
"""

VALID_CARGO_TOML = """\
[workspace]
members = ["crates/*"]

[profile.dev]
debug = "line-tables-only"
incremental = false

[profile.dev.package."*"]
debug = false

[profile.test]
debug = "line-tables-only"
incremental = false
"""


class CheckPolicyTests(unittest.TestCase):
    def make_passing_repo(self, tmp: Path) -> None:
        write_text(tmp / ".github/workflows/ci.yml", VALID_WORKFLOW)
        write_text(tmp / "Cargo.toml", VALID_CARGO_TOML)
        write_text(
            tmp / "crates/so-core/tests/sample.rs",
            '#[test]\nfn finds_bin() { let _ = std::env::current_exe(); }\n',
        )
        write_text(
            tmp / "crates/so-core/src/lib.rs",
            'pub fn run() { let _ = std::process::Command::new("git"); }\n',
        )
        write_text(tmp / "plugin/skills/a/SKILL.md", "# skill\n")
        write_text(tmp / "plugin-codex/skills/a/SKILL.md", "# skill\n")

    def test_passing_repo_returns_zero_and_ok(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = check_policy.main([str(root)])
            self.assertEqual(rc, 0)
            self.assertEqual(buf.getvalue().strip(), "check-policy: ok")

    def test_workflow_missing_timeout_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            write_text(
                root / ".github/workflows/ci.yml",
                VALID_WORKFLOW.replace("    timeout-minutes: 15\n", ""),
            )
            violations = check_policy.check_workflows(root)
            self.assertTrue(any("workflow-job-timeout" in v for v in violations))

    def test_workflow_missing_concurrency_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            write_text(
                root / ".github/workflows/ci.yml",
                VALID_WORKFLOW.replace(
                    "concurrency:\n  group: ci-${{ github.ref }}\n  cancel-in-progress: true\n",
                    "",
                ),
            )
            violations = check_policy.check_workflows(root)
            self.assertTrue(any("workflow-concurrency" in v for v in violations))

    def test_workflow_pr_without_paths_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            write_text(
                root / ".github/workflows/ci.yml",
                VALID_WORKFLOW.replace(
                    '    paths-ignore:\n      - "docs/plans/**"\n', ""
                ),
            )
            violations = check_policy.check_workflows(root)
            self.assertTrue(any("workflow-pr-paths" in v for v in violations))

    def test_workflow_allowlisted_release_passes_without_concurrency(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            write_text(
                root / ".github/workflows/release.yml",
                "name: Release\non:\n  push:\n    tags: ['v*']\njobs:\n  build:\n    runs-on: ubuntu-latest\n    timeout-minutes: 10\n",
            )
            self.assertEqual(check_policy.check_workflows(root), [])

    def test_cargo_profiles_fail_when_bad_and_pass_when_valid(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            self.assertEqual(check_policy.check_cargo_profiles(root), [])

            write_text(
                root / "Cargo.toml",
                VALID_CARGO_TOML.replace("incremental = false", "incremental = true"),
            )
            violations = check_policy.check_cargo_profiles(root)
            self.assertEqual(len(violations), 2)
            self.assertTrue(all("cargo-profile" in v for v in violations))

    def test_test_target_paths_fail_and_comments_ignored(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            write_text(
                root / "crates/so-core/tests/common/mod.rs",
                '/// docs mentioning target/debug/build\npub fn helper() {}\n',
            )
            self.assertEqual(check_policy.check_test_target_paths(root), [])

            write_text(
                root / "crates/so-core/tests/bad.rs",
                '#[test]\nfn bad() {\n    let _ = std::env::var("CARGO_TARGET_DIR");\n    let _ = "target/release/so";\n}\n',
            )
            violations = check_policy.check_test_target_paths(root)
            self.assertEqual(len(violations), 2)
            self.assertTrue(all("test-target-path" in v for v in violations))

    def test_shell_commands_fail_unless_allowlisted(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            write_text(
                root / "crates/so-core/src/bad.rs",
                'pub fn oops() { let _ = std::process::Command::new("/bin/bash"); }\n',
            )
            violations = check_policy.check_shell_commands(root)
            self.assertEqual(len(violations), 1)
            self.assertIn("shell-command", violations[0])

            # Allowlisted path should pass.
            write_text(
                root / "crates/so-supervisor/src/runs/review.rs",
                'pub fn ok() { let _ = std::process::Command::new("sh"); }\n',
            )
            self.assertEqual(
                [v for v in check_policy.check_shell_commands(root) if "review.rs" in v],
                [],
            )

    def test_skill_trees_fail_on_diff_or_extra_file(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.make_passing_repo(root)
            self.assertEqual(check_policy.check_skill_trees(root), [])

            write_text(root / "plugin-codex/skills/a/SKILL.md", "# drifted\n")
            violations = check_policy.check_skill_trees(root)
            self.assertEqual(len(violations), 1)
            self.assertIn("skill-tree-sync", violations[0])

            write_text(root / "plugin-codex/skills/a/SKILL.md", "# skill\n")
            write_text(root / "plugin/skills/b/SKILL.md", "# extra\n")
            violations = check_policy.check_skill_trees(root)
            self.assertEqual(len(violations), 1)
            self.assertIn("skill-tree-sync", violations[0])


if __name__ == "__main__":
    unittest.main()
