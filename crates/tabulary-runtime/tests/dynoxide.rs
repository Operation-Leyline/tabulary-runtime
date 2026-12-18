//! Runtime drivers through real SDK requests and an embedded DynamoDB emulator.

use std::time::Duration;

use aws_sdk_dynamodb::error::ProvideErrorMetadata;
use aws_sdk_dynamodb::types::{AttributeValue, Put, TransactWriteItem};
use tabulary::{ReadConsistency, Record, Table};
use tabulary_runtime::{
    BatchReadError, Item, RetryPolicy, TransactError, batch_get_all_strong, batch_get_strong,
    retry_typed_write, transact_with_retry,
};
use tabulary_test::{Answer, FaultyDdb, Local, TableSpec};

const ONE_TRY: RetryPolicy = RetryPolicy {
    attempts: 1,
    base: Duration::ZERO,
    cap: Duration::ZERO,
};
const TWO_TRIES: RetryPolicy = RetryPolicy {
    attempts: 2,
    ..ONE_TRY
};

#[derive(Record)]
#[tabulary(rename_all = "snake_case")]
struct Widget {
    #[tabulary(partition_key)]
    id: String,
    count: u32,
}

fn item(id: &str) -> Item {
    Item::from([("id".to_owned(), AttributeValue::S(id.to_owned()))])
}

#[tokio::test]
async fn typed_write_is_visible_to_a_strong_batch_read() {
    let local = Local::new();
    let tables = local.tables("typed", &[TableSpec::hash("id")]).await;
    let client = local.client();
    let table = Table::<Widget>::new(&tables[0]).unwrap();
    let row = Widget {
        id: "one".into(),
        count: 19,
    };
    let write = table.put(&row).expect_new().build().unwrap();
    retry_typed_write(ONE_TRY, |_| async {
        write.decode(write.apply(client.put_item()).send().await)
    })
    .await
    .unwrap();
    let rows = batch_get_strong(&client, &tables[0], vec![item("one"), item("absent")])
        .await
        .unwrap();
    let key = WidgetKey::new("one".to_owned()).unwrap();
    let read = table.get(key, ReadConsistency::Strong).build().unwrap();
    let value = read
        .decode(read.apply(client.get_item()).send().await)
        .unwrap();
    assert_eq!(value.item.unwrap().count, 19);
    assert_eq!(
        rows,
        [Item::from([
            ("id".into(), AttributeValue::S("one".into())),
            ("count".into(), AttributeValue::N("19".into())),
        ])]
    );
}

#[tokio::test]
async fn complete_batch_read_retries_unprocessed_keys() {
    let local = Local::new();
    let tables = local.tables("pending", &[TableSpec::hash("id")]).await;
    let table = &tables[0];
    local
        .client()
        .put_item()
        .table_name(table)
        .set_item(Some(item("one")))
        .send()
        .await
        .unwrap();
    let fault = FaultyDdb::for_local(&local).await;
    fault.answer("BatchGetItem", 0..1, Answer::UnprocessedBatch);
    let rows = batch_get_all_strong(&fault.client(), table, vec![item("one")], TWO_TRIES)
        .await
        .unwrap();
    assert_eq!(rows, [item("one")]);
    assert_eq!(fault.calls("BatchGetItem"), 2);
}

#[tokio::test]
async fn complete_batch_read_fails_at_its_no_progress_budget() {
    let local = Local::new();
    let tables = local.tables("exhausted", &[TableSpec::hash("id")]).await;
    let fault = FaultyDdb::for_local(&local).await;
    fault.answer("BatchGetItem", 0..3, Answer::UnprocessedBatch);
    let error = batch_get_all_strong(&fault.client(), &tables[0], vec![item("one")], TWO_TRIES)
        .await
        .unwrap_err();
    assert!(matches!(error, BatchReadError::Unprocessed));
    assert_eq!(fault.calls("BatchGetItem"), 2);
}

#[tokio::test]
async fn transaction_condition_wins_after_a_conflict_retry() {
    let local = Local::new();
    let tables = local.tables("conflict", &[TableSpec::hash("id")]).await;
    let table = &tables[0];
    local
        .client()
        .put_item()
        .table_name(table)
        .set_item(Some(item("one")))
        .send()
        .await
        .unwrap();
    let fault = FaultyDdb::for_local(&local).await;
    fault.answer(
        "TransactWriteItems",
        0..1,
        Answer::Cancelled(&["TransactionConflict"]),
    );
    let put = Put::builder()
        .table_name(table)
        .set_item(Some(item("one")))
        .condition_expression("attribute_not_exists(id)")
        .build()
        .unwrap();
    let request = fault
        .client()
        .transact_write_items()
        .transact_items(TransactWriteItem::builder().put(put).build());
    let error = transact_with_retry(TWO_TRIES, request).await.unwrap_err();
    assert!(matches!(error, TransactError::ConditionFailed(items) if items == [0]));
    assert_eq!(fault.calls("TransactWriteItems"), 2);
}

#[tokio::test]
async fn a_lost_reply_leaves_the_write_applied_once() {
    let local = Local::new();
    let tables = local.tables("lost", &[TableSpec::hash("id")]).await;
    let fault = FaultyDdb::for_local(&local).await;
    fault.answer("PutItem", 0..1, Answer::Lost);
    let error = fault
        .client()
        .put_item()
        .table_name(&tables[0])
        .set_item(Some(item("one")))
        .send()
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("InternalServerError"));
    assert_eq!(fault.calls("PutItem"), 1);
    let rows = batch_get_strong(&local.client(), &tables[0], vec![item("one")])
        .await
        .unwrap();
    assert_eq!(rows, [item("one")]);
}
