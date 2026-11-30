# AGENTS.md

klens is a Kafka web UI. The backend is a Rust crate in `src/` (axum, krafka) and the frontend is a React app in `web/` (TanStack Router and Query, shadcn).

## Conventions

- Optimize for the reader. Prefer clear names, short functions, and obvious control flow over compact code, and separate the logical steps inside a function with blank lines.
- Performance matters. Justify any new allocation, clone, Kafka round trip, blocking call on the async runtime, or extra render or refetch in the UI.
- The request sets the scope. When asked to refactor or clean up, do it fully, including existing code and comments that break these conventions. Otherwise leave unrelated code alone.
- Do not add a dependency unless the task needs it.
- Model the domain with structs and enums, and make invalid states unrepresentable where it is cheap.
- Comment only to explain a non-obvious why.

## Checks

Run the checks that cover what you changed. In Claude Code, hooks format each edited file and run the checks on stop.

- `cargo fmt --all`
- `mise run toml:fmt`
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`
- `cargo nextest run --workspace --exclude e2e`
- `mise run web:check`

Rust, web, and test conventions live in `.claude/rules/`.
