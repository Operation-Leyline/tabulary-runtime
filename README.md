# tabulary-runtime

`tabulary-runtime` executes DynamoDB requests with bounded retry and paging
policies. [tabulary](https://github.com/Operation-Leyline/tabulary) defines
typed records, expressions, prepared requests and cursors. An application
supplies its own AWS client, sets the per-operation deadline and decides what
a typed refusal means to its callers.

- `WriteFailure` classifies SDK and tabulary conditional failures,
  transaction conflicts, and transactions whose outcome is still pending.
  Transaction retries carry one `ClientRequestToken` across resends.
- `collect_pages` and `collect_cursor_pages` collect results under a page
  cap. Batch reads process unprocessed keys and surface exhaustion as a typed
  error. `batch_get_into` leaves partial rows available to its caller.
- `stored_number` supports integer attributes whose stored spelling is part
  of the schema.

## Quickstart

Use a workspace path or a Git revision for the runtime and enable the SDK
transport in your application. Both crates use edition 2024 and require
**Rust 1.97.1**. The DynamoDB SDK API floor is **1.130.0**.

```toml
[dependencies]
tabulary-runtime = { path = "../tabulary-runtime/crates/tabulary-runtime" }
aws-sdk-dynamodb = { version = "1.130.0", default-features = false, features = ["default-https-client", "rt-tokio"] }

[dev-dependencies]
tabulary-test = { path = "../tabulary-runtime/crates/tabulary-test" }
```

```rust
use aws_sdk_dynamodb::{Client, types::AttributeValue};
use tabulary_runtime::{BatchReadError, Item, batch_get_strong};

async fn account(client: &Client, table: &str, id: &str) -> Result<Vec<Item>, BatchReadError> {
    let key = Item::from([("id".into(), AttributeValue::S(id.into()))]);
    batch_get_strong(client, table, vec![key]).await
}
```

### Crucible idempotency

The default feature set is empty. Enable `crucible` for
`tabulary_runtime::idempotency::DynamoIdempotencyStore`, which implements
the Crucible `IdempotencyStore` trait at revision `65c5ae9ab`. Pass it an
SDK client and a table name, then pass the store to `Idempotency::new` with
your authenticated caller binding. Include issuer, principal and tenant in
that binding. Keep the application's Crucible dependency at the same revision
to use the same trait.

Provision the table with the string partition key `idempotencyKey`, no sort
key, and DynamoDB TTL enabled on `expiresAt`. Each claim uses a conditional
put with `ALL_OLD`. Settlement checks the attempt ID. The store preserves
Crucible's response text, including terminal refusal records, and supports
existing records that contain only a whole-second expiry. Restrict access
to the table because replayable responses can contain sensitive fields.

### Test fixtures

Keep `tabulary-test` in `[dev-dependencies]`. `Local` starts one in-memory
dynoxide server per test process. `Local::tables` creates fixture tables and
returns a guard that deletes them on drop. `FaultyDdb` can forward to the
emulator, inject a modeled cancellation, leave batch keys unprocessed, or
apply a write and drop its reply while the SDK's own retries are disabled.
Set `TABULARY_TEST_ENDPOINT` to an HTTP loopback address to use another local
DynamoDB implementation.

## Verification

```sh
cargo +1.97.1 fmt --all -- --check
cargo +1.97.1 clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +1.97.1 check --locked -p tabulary-runtime --no-default-features
cargo +1.97.1 test --locked --workspace --all-features
RUSTUP_TOOLCHAIN=1.97.1 python3 scripts/check_sdk_features.py --all-features
```

The integration tests run against the pinned in-process emulator. Live
DynamoDB verification requires a separate service test.

Licensed under [Apache 2.0](LICENSE).
