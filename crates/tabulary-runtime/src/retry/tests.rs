//! Wire and policy tests for bounded write retries.

use super::*;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::types::{AttributeValue, Put, TransactWriteItem};

#[test]
fn retry_delays_climb_to_the_cap_and_carry_jitter() {
    let policy = RetryPolicy {
        attempts: 4,
        base: Duration::from_millis(10),
        cap: Duration::from_millis(25),
    };
    for (attempt, expected) in [(0, 17), (1, 27), (2, 32), (7, 32)] {
        assert_eq!(
            policy.delay_with_entropy(attempt, 7),
            Duration::from_millis(expected)
        );
    }
}

#[test]
fn a_long_steps_jitter_can_exceed_one_byte() {
    assert_eq!(
        RetryPolicy::LEDGER.delay_with_entropy(16, 1_999),
        Duration::from_millis(1_999)
    );
}

/// A client whose every call goes to `endpoint`, with the SDK's own
/// retries off so each attempt is exactly one request.
fn client(endpoint: String) -> aws_sdk_dynamodb::Client {
    let config = aws_sdk_dynamodb::Config::builder()
        .behavior_version_latest()
        .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
            "test", "test", None, None, "local",
        ))
        .retry_config(aws_sdk_dynamodb::config::retry::RetryConfig::standard().with_max_attempts(1))
        .endpoint_url(endpoint)
        .build();
    aws_sdk_dynamodb::Client::from_conf(config)
}

/// The retry loop against a peer that cancels with a transient code
/// twice, then a refusal and a validation fault — each attempt's outcome is
/// what the classifier said, and only the transient ones were retried.
#[tokio::test]
async fn transient_conflicts_retry_and_every_other_failure_returns_at_once() {
    use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};
    use std::sync::{Arc, Mutex};

    let script: Arc<Mutex<Vec<Option<&'static str>>>> = Arc::new(Mutex::new(vec![
        Some("TransactionConflict"),
        Some("TransactionConflict"),
        None,
        Some("ConditionalCheckFailed"),
        Some("ValidationError"),
        Some("TransactionConflict"),
        Some("TransactionConflict"),
        Some("TransactionConflict"),
        Some("TransactionConflict"),
        Some("ConditionalCheckFailed"),
    ]));
    let calls = Arc::new(Mutex::new(0u32));
    let peer = {
        let script = script.clone();
        let calls = calls.clone();
        move || {
            let script = script.clone();
            let calls = calls.clone();
            async move {
                *calls.lock().unwrap() += 1;
                let next = script.lock().unwrap().remove(0);
                match next {
                    None => Json(serde_json::json!({})).into_response(),
                    Some(code) => (
                        StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({
                            "__type": "com.amazonaws.dynamodb.v20120810#TransactionCanceledException",
                            "message": "cancelled",
                            "CancellationReasons": [{"Code": "None"}, {"Code": code}]
                        })),
                    )
                        .into_response(),
                }
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/", post(peer)))
            .await
            .unwrap();
    });
    let ddb = client(endpoint);
    let policy = RetryPolicy {
        attempts: 3,
        base: Duration::from_millis(1),
        cap: Duration::from_millis(2),
    };
    let write = || {
        TransactWriteItem::builder()
            .put(
                Put::builder()
                    .table_name("t")
                    .item("pk", AttributeValue::S("k".into()))
                    .build()
                    .unwrap(),
            )
            .build()
    };
    let request = || ddb.transact_write_items().transact_items(write());

    assert!(transact_with_retry(policy, request()).await.is_ok());
    assert_eq!(*calls.lock().unwrap(), 3, "two conflicts, then success");

    assert!(matches!(
        transact_with_retry(policy, request()).await,
        Err(TransactError::ConditionFailed(items)) if items == vec![1]
    ));
    assert_eq!(*calls.lock().unwrap(), 4, "a refusal is never retried");

    let Err(TransactError::Other(fault)) = transact_with_retry(policy, request()).await else {
        panic!("expected the validation fault");
    };
    let fault = fault.into_service_error();
    let TransactWriteItemsError::TransactionCanceledException(cancel) = fault else {
        panic!("expected the original DynamoDB cancellation, got {fault:?}");
    };
    assert_eq!(
        cancel.cancellation_reasons()[1].code(),
        Some("ValidationError")
    );
    assert_eq!(
        *calls.lock().unwrap(),
        5,
        "a validation fault is never retried"
    );

    let exhausted = transact_with_retry(policy, request()).await;
    assert!(matches!(
        exhausted,
        Err(TransactError::Exhausted { attempts: 3, .. })
    ));
    assert_eq!(*calls.lock().unwrap(), 8);
    // The text carries the cancellation, not just the SDK's summary.
    let text = exhausted.unwrap_err().to_string();
    assert!(text.contains("TransactionCanceledException"), "{text}");

    // Unclassified, the refusal after a conflict is the SDK's own error.
    let refused = retry_conflicts(policy, request()).await.unwrap_err();
    assert_eq!(
        WriteFailure::classify(&refused),
        WriteFailure::ConditionFailed(vec![1])
    );
    assert_eq!(
        *calls.lock().unwrap(),
        10,
        "one conflict retried, then the refusal"
    );
    server.abort();
}

/// A peer answering each `UpdateItem` with the next scripted error
/// type (`None` is success), and how many requests it has seen.
async fn update_peer(
    script: Vec<Option<&'static str>>,
) -> (
    aws_sdk_dynamodb::Client,
    std::sync::Arc<std::sync::Mutex<u32>>,
    tokio::task::JoinHandle<()>,
) {
    use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};
    use std::sync::{Arc, Mutex};

    let script = Arc::new(Mutex::new(script));
    let calls = Arc::new(Mutex::new(0u32));
    let peer = {
        let (script, calls) = (script.clone(), calls.clone());
        move || {
            let (script, calls) = (script.clone(), calls.clone());
            async move {
                *calls.lock().unwrap() += 1;
                match script.lock().unwrap().remove(0) {
                    None => Json(serde_json::json!({})).into_response(),
                    Some(kind) => (
                        StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({
                            "__type": format!("com.amazonaws.dynamodb.v20120810#{kind}"),
                            "message": "Transaction is ongoing for the item"
                        })),
                    )
                        .into_response(),
                }
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/", post(peer)))
            .await
            .unwrap();
    });
    (client(endpoint), calls, server)
}

/// Three attempts with no wait at all, so these tests neither sleep nor
/// depend on jitter.
const QUICK: RetryPolicy = RetryPolicy {
    attempts: 3,
    base: Duration::ZERO,
    cap: Duration::ZERO,
};

/// A policy for tests relies on this: zero base and cap mean no wait and
/// no jitter, at every attempt.
#[test]
fn a_zero_policy_never_waits() {
    for attempt in [0, 1, 2, 16, u32::MAX] {
        assert_eq!(QUICK.delay(attempt), Duration::ZERO, "attempt {attempt}");
    }
}

fn update(
    ddb: &aws_sdk_dynamodb::Client,
) -> aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder {
    ddb.update_item()
        .table_name("t")
        .key("pk", AttributeValue::S("k".into()))
        .update_expression("SET a = :a")
        .expression_attribute_values(":a", AttributeValue::S("v".into()))
}

/// A transaction held the item for two attempts and released it: the
/// write lands on the third, and nothing but that write was re-sent.
#[tokio::test]
async fn a_single_item_write_retries_through_a_transaction_conflict() {
    let (ddb, calls, server) = update_peer(vec![
        Some("TransactionConflictException"),
        Some("TransactionConflictException"),
        None,
    ])
    .await;
    let sent = std::sync::atomic::AtomicU32::new(0);
    let result = retry_write(QUICK, |attempt| {
        sent.store(attempt, std::sync::atomic::Ordering::SeqCst);
        update(&ddb).send()
    })
    .await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(*calls.lock().unwrap(), 3);
    assert_eq!(sent.load(std::sync::atomic::Ordering::SeqCst), 2);
    server.abort();
}

/// A transaction that never lets go leaves the SDK's own error, still
/// classified as a conflict, after exactly the policy's attempts.
#[tokio::test]
async fn a_single_item_write_gives_up_on_a_conflict_after_its_attempts() {
    let (ddb, calls, server) = update_peer(vec![Some("TransactionConflictException"); 3]).await;
    let error = retry_write(QUICK, |_| update(&ddb).send())
        .await
        .unwrap_err();
    assert_eq!(WriteFailure::of_write(&error), WriteFailure::Conflict);
    assert_eq!(*calls.lock().unwrap(), 3);
    server.abort();
}

/// A failed condition is a fact about the row, not contention: it comes
/// back on the first attempt for the caller to act on.
#[tokio::test]
async fn a_single_item_write_does_not_retry_a_failed_condition() {
    let (ddb, calls, server) =
        update_peer(vec![Some("ConditionalCheckFailedException"), None]).await;
    let error = retry_write(QUICK, |_| update(&ddb).send())
        .await
        .unwrap_err();
    assert_eq!(
        WriteFailure::of_write(&error),
        WriteFailure::ConditionFailed(vec![0])
    );
    assert_eq!(*calls.lock().unwrap(), 1);
    server.abort();
}

/// A fault (here a validation error) is neither a refusal nor
/// transient, so it is not retried either.
#[tokio::test]
async fn a_single_item_write_does_not_retry_a_fault() {
    let (ddb, calls, server) = update_peer(vec![Some("ValidationException"), None]).await;
    let error = retry_write(QUICK, |_| update(&ddb).send())
        .await
        .unwrap_err();
    assert_eq!(WriteFailure::of_write(&error), WriteFailure::Other);
    assert_eq!(*calls.lock().unwrap(), 1);
    server.abort();
}

/// A one-attribute row, so a typed request has a record to prepare.
#[derive(Debug, tabulary::Record)]
#[tabulary(rename_all = "camelCase")]
struct Row {
    #[tabulary(partition_key)]
    pk: String,
    a: String,
}

/// The same update as [`update`], prepared by tabulary and sent once per
/// attempt: the request is built once, only the send repeats.
async fn typed_update(
    ddb: &aws_sdk_dynamodb::Client,
) -> Result<(), WriteError<Row, UpdateItemError>> {
    let request = tabulary::Table::<Row>::new("t")
        .unwrap()
        .update(RowKey::new("k".into()).unwrap())
        .changes(tabulary::Update::new().and(RowAttrs::A.set("v".into())))
        .build()
        .unwrap();
    let request = &request;
    retry_typed_write(QUICK, |_| async move {
        request
            .decode(request.apply(ddb.update_item()).send().await)
            .map(drop)
    })
    .await
}

#[tokio::test]
async fn a_typed_write_retries_through_a_transaction_conflict() {
    let (ddb, calls, server) = update_peer(vec![
        Some("TransactionConflictException"),
        Some("ThrottlingException"),
        None,
    ])
    .await;
    let result = typed_update(&ddb).await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(*calls.lock().unwrap(), 3);
    server.abort();
}

#[tokio::test]
async fn a_typed_write_does_not_retry_a_failed_condition_or_a_fault() {
    for (kind, meaning) in [
        (
            "ConditionalCheckFailedException",
            WriteFailure::ConditionFailed(vec![0]),
        ),
        ("ValidationException", WriteFailure::Other),
    ] {
        let (ddb, calls, server) = update_peer(vec![Some(kind), None]).await;
        let result = typed_update(&ddb).await;
        let error = result.unwrap_err();
        assert_eq!(WriteFailure::of_typed_write(&error), meaning, "{kind}");
        assert_eq!(*calls.lock().unwrap(), 1, "{kind}");
        server.abort();
    }
}

/// A typed transaction cancelled by contention is retried; one cancelled
/// by a failed condition returns at once with its typed reasons.
#[tokio::test]
async fn a_typed_transaction_retries_only_a_transient_cancellation() {
    use aws_sdk_dynamodb::config::http::HttpResponse;
    use aws_sdk_dynamodb::types::CancellationReason;
    use aws_sdk_dynamodb::types::error::TransactionCanceledException;
    use aws_smithy_types::body::SdkBody;

    let table = tabulary::Table::<Row>::new("t").unwrap();
    let row = Row {
        pk: "k".into(),
        a: "v".into(),
    };
    let request = tabulary::transaction(table.put(&row).expect_new().into_tx().unwrap())
        .build()
        .unwrap();
    let cancelled = |code: &str| {
        SdkError::service_error(
            TransactWriteItemsError::TransactionCanceledException(
                TransactionCanceledException::builder()
                    .cancellation_reasons(CancellationReason::builder().code(code).build())
                    .build(),
            ),
            HttpResponse::new(400.try_into().unwrap(), SdkBody::empty()),
        )
    };
    let mut script = vec![
        Err(cancelled("TransactionConflict")),
        Err(cancelled("ConditionalCheckFailed")),
        Ok(TransactWriteItemsOutput::builder().build()),
    ];
    let mut sent = 0;
    let ddb = client("http://127.0.0.1:9".into());
    let call = request.apply(ddb.transact_write_items());
    let error = retry_typed_transaction(QUICK, call, |_, _| {
        sent += 1;
        std::future::ready(request.decode(script.remove(0)))
    })
    .await
    .unwrap_err();
    assert_eq!(sent, 2);
    let TxError::Cancelled(cancellation) = error else {
        panic!("a refused condition is a cancellation");
    };
    assert_eq!(
        WriteFailure::of_cancellation(&cancellation),
        WriteFailure::ConditionFailed(vec![0])
    );
    assert_eq!(
        cancellation.reasons.kind,
        tabulary::FailureKind::ConditionFailed
    );
}

/// A peer answering each transaction with the next scripted error type
/// (`None` is success; `TransactionConflict` is a cancellation for that
/// reason, and `TransactionCanceledException` one for a refused
/// condition), keeping every request body it was sent.
async fn transaction_peer(
    script: Vec<Option<&'static str>>,
) -> (
    aws_sdk_dynamodb::Client,
    std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    tokio::task::JoinHandle<()>,
) {
    use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};
    use std::sync::{Arc, Mutex};

    let script = Arc::new(Mutex::new(script));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let peer = {
        let (script, sent) = (script.clone(), sent.clone());
        move |body: String| {
            let (script, sent) = (script.clone(), sent.clone());
            async move {
                sent.lock()
                    .unwrap()
                    .push(serde_json::from_str(&body).unwrap());
                match script.lock().unwrap().remove(0) {
                    None => Json(serde_json::json!({})).into_response(),
                    Some(kind) => {
                        let (kind, reason) = match kind {
                            "TransactionConflict" => ("TransactionCanceledException", kind),
                            kind => (kind, "ConditionalCheckFailed"),
                        };
                        (
                            StatusCode::BAD_REQUEST,
                            Json(serde_json::json!({
                                "__type": format!("com.amazonaws.dynamodb.v20120810#{kind}"),
                                "message": "refused",
                                "CancellationReasons": [{"Code": reason}]
                            })),
                        )
                            .into_response()
                    }
                }
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/", post(peer)))
            .await
            .unwrap();
    });
    (client(endpoint), sent, server)
}

fn put(ddb: &aws_sdk_dynamodb::Client) -> TransactWriteItemsFluentBuilder {
    let put = Put::builder()
        .table_name("t")
        .item("pk", AttributeValue::S("k".into()))
        .build()
        .unwrap();
    ddb.transact_write_items()
        .transact_items(TransactWriteItem::builder().put(put).build())
}

fn token(body: &serde_json::Value) -> &str {
    body["ClientRequestToken"].as_str().unwrap()
}

/// The earlier send settles and the resend, byte for byte the same
/// request under the same token, reads its success. The next
/// transaction gets a token of its own.
#[tokio::test]
async fn a_transaction_in_progress_is_resent_under_its_token_until_it_answers() {
    const RUNNING: Option<&str> = Some("TransactionInProgressException");
    let (ddb, sent, server) = transaction_peer(vec![RUNNING, RUNNING, None, None]).await;
    transact_with_retry(QUICK, put(&ddb)).await.unwrap();
    transact_with_retry(QUICK, put(&ddb)).await.unwrap();
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 4);
    assert_eq!(sent[1], sent[0]);
    assert_eq!(sent[2], sent[0]);
    assert_ne!(token(&sent[3]), token(&sent[0]));
    server.abort();
}

#[tokio::test]
async fn a_callers_own_token_is_the_one_sent() {
    let (ddb, sent, server) =
        transaction_peer(vec![Some("TransactionInProgressException"), None]).await;
    retry_conflicts(QUICK, put(&ddb).client_request_token("mine"))
        .await
        .unwrap();
    let sent = sent.lock().unwrap();
    assert_eq!([token(&sent[0]), token(&sent[1])], ["mine", "mine"]);
    server.abort();
}

/// A caller that handles contention itself still never sees a send in
/// progress while attempts remain, and sees its conflict at once.
#[tokio::test]
async fn resending_in_progress_leaves_a_conflict_to_the_caller() {
    let (ddb, sent, server) = transaction_peer(vec![
        Some("TransactionInProgressException"),
        Some("TransactionConflict"),
        None,
    ])
    .await;
    let error = resend_in_progress(QUICK, put(&ddb)).await.unwrap_err();
    assert_eq!(WriteFailure::classify(&error), WriteFailure::Conflict);
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(token(&sent[1]), token(&sent[0]));
    server.abort();
}

/// A long ladder takes only [`IN_PROGRESS_ATTEMPTS`] of these answers,
/// and a conflict between them uses none of that budget.
#[tokio::test]
async fn a_long_ladder_takes_only_a_few_in_progress_answers() {
    const RUNNING: Option<&str> = Some("TransactionInProgressException");
    let (ddb, sent, server) = transaction_peer(vec![
        RUNNING,
        Some("TransactionConflict"),
        RUNNING,
        RUNNING,
        None,
    ])
    .await;
    let policy = RetryPolicy {
        attempts: 8,
        ..QUICK
    };
    let error = transact_with_retry(policy, put(&ddb)).await.unwrap_err();
    assert!(error.may_have_committed(), "{error}");
    assert_eq!(sent.lock().unwrap().len(), 4);
    server.abort();
}

/// One that never settles stops at the attempt bound, as a transient
/// failure that says it may still commit.
#[tokio::test]
async fn a_transaction_that_stays_in_progress_gives_up_after_its_attempts() {
    let (ddb, sent, server) =
        transaction_peer(vec![Some("TransactionInProgressException"); 4]).await;
    let error = transact_with_retry(QUICK, put(&ddb)).await.unwrap_err();
    assert!(matches!(
        error,
        TransactError::Exhausted { attempts: 3, .. }
    ));
    assert!(error.may_have_committed(), "{error}");
    assert_eq!(sent.lock().unwrap().len(), 3);
    server.abort();
}

#[tokio::test]
async fn a_mismatched_token_or_a_refused_condition_is_sent_once() {
    for (kind, meaning) in [
        ("IdempotentParameterMismatchException", WriteFailure::Other),
        (
            "TransactionCanceledException",
            WriteFailure::ConditionFailed(vec![0]),
        ),
    ] {
        let (ddb, sent, server) = transaction_peer(vec![Some(kind), None]).await;
        let error = retry_conflicts(QUICK, put(&ddb)).await.unwrap_err();
        assert_eq!(WriteFailure::classify(&error), meaning, "{kind}");
        assert!(!TransactError::classify(error, 1).may_have_committed());
        assert_eq!(sent.lock().unwrap().len(), 1, "{kind}");
        server.abort();
    }
}

#[tokio::test]
async fn a_typed_transaction_in_progress_is_resent_under_its_token() {
    let (ddb, sent, server) =
        transaction_peer(vec![Some("TransactionInProgressException"), None]).await;
    let table = tabulary::Table::<Row>::new("t").unwrap();
    let row = Row {
        pk: "k".into(),
        a: "v".into(),
    };
    let request = tabulary::transaction(table.put(&row).into_tx().unwrap())
        .build()
        .unwrap();
    let call = request.apply(ddb.transact_write_items());
    let request = &request;
    retry_typed_transaction(QUICK, call, |_, call| async move {
        request.decode(call.send().await)
    })
    .await
    .unwrap();
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(token(&sent[1]), token(&sent[0]));
    server.abort();
}
