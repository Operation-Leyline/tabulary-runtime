# Workspace instructions

- Use Rust 1.97.1 and edition 2024. Both crates forbid unsafe code.
- `tabulary-runtime` executes and retries SDK and tabulary requests. Preserve
  modeled error types until callers have classified the failure. Keep retries
  bounded and reuse the same client request token for a transaction resend.
- The runtime's normal dependencies must leave DynamoDB SDK features off.
  The caller owns the SDK transport and client configuration. Keep Crucible
  optional and keep `tabulary-test` in dev-dependencies.
- `tabulary-test` owns the process-local emulator, fixture tables and HTTP
  proxy. Use operating-system-assigned loopback ports and hold the table
  guard for the duration of the test. Use the emulator to verify conditions
  and concurrent claims. Assert observable outcomes and modeled failures.
- Keep the exact tabulary, Crucible and dynoxide revisions in the manifests.
  Commit the lockfile and use `--locked` for verification.

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo check --locked -p tabulary-runtime --no-default-features
cargo test --locked --workspace --all-features
python3 scripts/check_sdk_features.py --no-default-features
python3 scripts/check_sdk_features.py --all-features
```
