# GooseDB engineering guidelines

Read [CONTRIBUTING.md](CONTRIBUTING.md) before planning or changing the repository. It defines the development workflow, engine constraints, testing, documentation, and PR conventions. Use [ARCHITECTURE.md](ARCHITECTURE.md) to locate the subsystem involved.

## Source, test, and snapshot layout (`cargo x policy`)

- Keep production code under `crates/<crate>/src/` and avoid single-entry nested module directories (`foo/mod.rs` with a single child file).
- Keep `src/` completely free of `.snap` files and `snapshots/` directories (mechanically enforced by `cargo x policy`).
- Place all new integration, behavior, differential, and snapshot tests under `crates/<crate>/tests/` (with snapshots under `crates/<crate>/tests/snapshots/`). Reserve inline `#[cfg(test)]` blocks in `src/` strictly for private invariants that cannot be tested through public interfaces.

## Optimizer debugging and PR requirements

- When investigating any optimizer bug, missed rewrite, plan regression, or verification error, run `cargo x trace-opt "<SQL>"` first (with `--facts`, `--all-passes`, `--why-not <rule|all>`, and `--verify`) to pinpoint the first diverging pass before editing code.
- Every optimizer PR must include both a **positive** transform-trace snapshot (showing the rule firing with `initial -> [pass + facts] -> final`) and a **negative** guard trace snapshot (showing the rule staying unchanged under a safety guard with `--all-passes` / `--why-not`) under `crates/goose-optimizer/tests/`.

Update the contributor guide when the workflow changes. Run its applicable verification commands before handing off a change.
