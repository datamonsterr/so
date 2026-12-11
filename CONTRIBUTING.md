# Contributing

## Development setup

Install the Rust toolchain in [rust-toolchain.toml](rust-toolchain.toml), Node 24 (see [web/.nvmrc](web/.nvmrc)), and `pnpm`.

Enable git hooks once:

```sh
scripts/setup-hooks.sh
```

Orca workspaces run `orca.yaml` setup to install web dependencies and isolate the Cargo target; archiving removes its target and stops its workspace processes. Env files are copied from the main checkout when available.

Build and test manually:

```sh
pnpm -C web install --frozen-lockfile
pnpm -C web build
cargo build --workspace
cargo test --workspace
```

Run the full local gate before pushing:

```sh
scripts/check.sh
```

Use `scripts/check.sh --rust-only` or `scripts/check.sh --web-only` to narrow the run while iterating.

## Pull requests and commits

Follow [CLAUDE.md](CLAUDE.md) for branch, local check, and draft-PR rules.

Use [Conventional Commits](https://www.conventionalcommits.org/) (`type(scope): summary`): `feat(router): ...`, `fix(so-router): ...`, `refactor(router): ...`, `test(supervisor): ...`, `docs(plans): ...`, `chore(deps): ...`.
