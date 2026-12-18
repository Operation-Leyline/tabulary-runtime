//! The Crucible store contract through DynamoDB's actual conditions.

#![cfg(feature = "crucible")]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::types::AttributeValue;
use crucible_server_runtime_rust::idempotency::{
    Claim, Fingerprint, IdempotencyKey, IdempotencyStore, Ownership, StoredResponse,
};
use tabulary_runtime::idempotency::DynamoIdempotencyStore;
use tabulary_test::{Answer, FaultyDdb, Local, TableSpec, Tables};

const AT: Duration = Duration::from_secs(1_900_000_000);
const LEASE: Duration = Duration::from_millis(250);
const RETENTION: Duration = Duration::from_secs(86_400);

fn now() -> SystemTime {
    UNIX_EPOCH + AT
}

fn key(tenant: &str) -> IdempotencyKey {
    IdempotencyKey::new(
        "test#Service",
        "test#Create",
        Some(format!("principal/{tenant}")),
        "token",
    )
}

fn fingerprint(byte: &str) -> Fingerprint {
    Fingerprint::from_hex(&byte.repeat(32)).unwrap()
}

async fn fixture() -> (Tables, DynamoIdempotencyStore) {
    let local = Local::new();
    let tables = local
        .tables("claims", &[TableSpec::hash("idempotencyKey")])
        .await;
    let store = DynamoIdempotencyStore::new(local.client(), &tables[0]);
    (tables, store)
}

#[tokio::test]
async fn concurrent_claims_have_one_fresh_winner() {
    let (_tables, store) = fixture().await;
    let key = key("one");
    let a = fingerprint("12");
    let b = fingerprint("34");
    let (first, second) = tokio::join!(
        store.claim(&key, &a, "first", now(), now() + LEASE),
        store.claim(&key, &b, "second", now(), now() + LEASE),
    );
    let claims = (first.unwrap(), second.unwrap());
    assert!(
        claims == (Claim::Fresh, Claim::InFlight { fingerprint: a })
            || claims == (Claim::InFlight { fingerprint: b }, Claim::Fresh),
        "{claims:?}"
    );
}

#[tokio::test]
async fn a_token_in_one_tenant_cannot_claim_another_tenants_receipt() {
    let (_tables, store) = fixture().await;
    let a = key("one");
    let b = key("two");
    let fingerprint = fingerprint("12");
    assert_eq!(
        store
            .claim(&a, &fingerprint, "first", now(), now() + LEASE)
            .await
            .unwrap(),
        Claim::Fresh
    );
    let response = StoredResponse::new(r#"{"apiVersion":"v1","output":{"id":"private"}}"#);
    assert_eq!(
        store
            .complete(&a, "first", &response, now() + RETENTION)
            .await
            .unwrap(),
        Ownership::Held
    );
    assert_eq!(
        store
            .claim(&b, &fingerprint, "other", now(), now() + LEASE)
            .await
            .unwrap(),
        Claim::Fresh
    );
    assert_eq!(
        store
            .claim(&a, &fingerprint, "retry", now(), now() + LEASE)
            .await
            .unwrap(),
        Claim::Replay {
            fingerprint,
            response
        }
    );
}

#[tokio::test]
async fn expiry_inside_a_second_allows_takeover_and_fences_every_stale_settlement() {
    let (_tables, store) = fixture().await;
    let key = key("one");
    let old = fingerprint("12");
    let new = fingerprint("34");
    let expires = now() + LEASE;
    assert_eq!(
        store
            .claim(&key, &old, "old", now(), expires)
            .await
            .unwrap(),
        Claim::Fresh
    );
    assert_eq!(
        store
            .claim(
                &key,
                &new,
                "new",
                expires - Duration::from_nanos(1),
                expires + LEASE
            )
            .await
            .unwrap(),
        Claim::InFlight { fingerprint: old }
    );
    assert_eq!(
        store
            .claim(&key, &new, "new", expires, expires + LEASE)
            .await
            .unwrap(),
        Claim::Fresh
    );
    assert_eq!(store.release(&key, "old").await.unwrap(), Ownership::Lost);
    assert_eq!(
        store.hold(&key, "old", now() + RETENTION).await.unwrap(),
        Ownership::Lost
    );
    let response = StoredResponse::new(r#"{"apiVersion":"v1","outcome":"failed"}"#);
    assert_eq!(
        store
            .complete(&key, "old", &response, now() + RETENTION)
            .await
            .unwrap(),
        Ownership::Lost
    );
    assert_eq!(store.release(&key, "new").await.unwrap(), Ownership::Held);
    assert_eq!(
        store
            .claim(&key, &new, "retry", expires, expires + LEASE)
            .await
            .unwrap(),
        Claim::Fresh
    );
}

#[tokio::test]
async fn an_extended_claim_can_be_released_after_abandon() {
    let (_tables, store) = fixture().await;
    let key = key("one");
    let fingerprint = fingerprint("12");
    let later = now() + LEASE;
    assert_eq!(
        store
            .claim(&key, &fingerprint, "first", now(), later)
            .await
            .unwrap(),
        Claim::Fresh
    );
    assert_eq!(
        store.hold(&key, "first", now() + RETENTION).await.unwrap(),
        Ownership::Held
    );
    assert_eq!(
        store
            .claim(&key, &fingerprint, "retry", later, later + LEASE)
            .await
            .unwrap(),
        Claim::InFlight { fingerprint }
    );
    assert_eq!(store.release(&key, "first").await.unwrap(), Ownership::Held);
    assert_eq!(
        store
            .claim(&key, &fingerprint, "retry", later, later + LEASE)
            .await
            .unwrap(),
        Claim::Fresh
    );
}

#[tokio::test]
async fn terminal_failure_stays_replayable_and_cannot_be_released() {
    let (_tables, store) = fixture().await;
    let key = key("one");
    let fingerprint = fingerprint("12");
    assert_eq!(
        store
            .claim(&key, &fingerprint, "first", now(), now() + LEASE)
            .await
            .unwrap(),
        Claim::Fresh
    );
    let response = StoredResponse::new(r#"{"apiVersion":"v1","outcome":"failed"}"#);
    assert_eq!(
        store
            .complete(&key, "first", &response, now() + RETENTION)
            .await
            .unwrap(),
        Ownership::Held
    );
    assert_eq!(store.release(&key, "first").await.unwrap(), Ownership::Lost);
    let later = now() + LEASE;
    assert_eq!(
        store
            .claim(&key, &fingerprint, "retry", later, later + LEASE)
            .await
            .unwrap(),
        Claim::Replay {
            fingerprint,
            response
        }
    );
}

#[tokio::test]
async fn malformed_winning_item_fails_closed() {
    let (tables, store) = fixture().await;
    let key = key("one");
    tables
        .local()
        .client()
        .put_item()
        .table_name(&tables[0])
        .item("idempotencyKey", AttributeValue::S(key.digest()))
        .item(
            "expiresAt",
            AttributeValue::N((AT + RETENTION).as_secs().to_string()),
        )
        .item("fingerprint", AttributeValue::S("invalid".into()))
        .send()
        .await
        .unwrap();
    let error = store
        .claim(&key, &fingerprint("12"), "new", now(), now() + LEASE)
        .await
        .unwrap_err();
    assert!(error.chain().contains("invalid fingerprint"));
}

#[tokio::test]
async fn an_ambiguous_claim_write_is_an_outage_and_remains_releasable() {
    let (tables, _) = fixture().await;
    let fault = FaultyDdb::for_local(tables.local()).await;
    let store = DynamoIdempotencyStore::new(fault.client(), &tables[0]);
    let key = key("one");
    let fingerprint = fingerprint("12");
    fault.answer("PutItem", 0..1, Answer::Lost);
    let error = store
        .claim(&key, &fingerprint, "first", now(), now() + LEASE)
        .await
        .unwrap_err();
    assert!(
        error
            .chain()
            .contains("PutItem failed (InternalServerError)")
    );
    assert_eq!(store.release(&key, "first").await.unwrap(), Ownership::Held);
}

#[tokio::test]
async fn a_legacy_receipt_replays_until_its_whole_second_expiry() {
    let (tables, store) = fixture().await;
    let key = key("one");
    let fingerprint = fingerprint("12");
    let expiry = now() + RETENTION;
    let response = StoredResponse::new(r#"{"apiVersion":"v1","output":{"id":"original"}}"#);
    tables
        .local()
        .client()
        .put_item()
        .table_name(&tables[0])
        .item("idempotencyKey", AttributeValue::S(key.digest()))
        .item(
            "expiresAt",
            AttributeValue::N((AT + RETENTION).as_secs().to_string()),
        )
        .item("fingerprint", AttributeValue::S(fingerprint.to_hex()))
        .item("response", AttributeValue::S(response.as_str().to_owned()))
        .send()
        .await
        .unwrap();
    assert_eq!(
        store
            .claim(
                &key,
                &fingerprint,
                "new",
                expiry - Duration::from_nanos(1),
                expiry + LEASE
            )
            .await
            .unwrap(),
        Claim::Replay {
            fingerprint,
            response
        }
    );
    assert_eq!(
        store
            .claim(&key, &fingerprint, "new", expiry, expiry + LEASE)
            .await
            .unwrap(),
        Claim::Fresh
    );
}
