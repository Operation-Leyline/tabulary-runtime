//! Reading a batch of rows by key.
//!
//! `BatchGetItem` may answer with only some of the rows asked for and name
//! the keys it left unprocessed: when the answer reaches 16 MB, when more
//! than 1 MB is read from one partition, and when a partition is over its
//! rate (the DynamoDB API reference, `BatchGetItem`). A caller that ignores
//! those keys reads a shorter table than the one that exists, so every read
//! here asks for them again, within a bound, and otherwise fails: a missing
//! row always means the row is not there.
//!
//! [`batch_get`] and [`batch_get_strong`] take three answers and then fail,
//! dropping the rows those returned. That serves rows a few answers hold.
//! [`batch_get_into`] is bounded the same and leaves what it read with the
//! caller, for one to whom some rows are better than none.
//! [`batch_get_all`] and [`batch_get_all_strong`] keep what every answer
//! returns and count only the answers that brought nothing, for rows of any
//! size.

use std::fmt;

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::{BuildError, SdkError};
use aws_sdk_dynamodb::operation::batch_get_item::BatchGetItemError;
use aws_sdk_dynamodb::types::{KeysAndAttributes, ReturnConsumedCapacity};
use std::collections::HashMap;

use crate::Item;
use crate::retry::RetryPolicy;

/// Reads of the keys DynamoDB left unprocessed, after the first read: a
/// bounded handful, since the caller's own request is waiting.
const UNPROCESSED_RETRIES: usize = 2;

/// Why a batch read did not return every row that exists.
#[derive(Debug)]
pub enum BatchReadError {
    /// The request could not be built (an empty or oversized key list).
    Build(BuildError),
    /// DynamoDB or the transport refused the read.
    Read(Box<SdkError<BatchGetItemError>>),
    /// Keys were still unprocessed when the read gave up. From
    /// [`batch_get`] and [`batch_get_strong`] that is after three answers,
    /// which rows too large for them also cause. From [`batch_get_all`]
    /// and [`batch_get_all_strong`] it is after its policy's attempts of
    /// answers that brought nothing: the table's rate, and no word on the
    /// rows.
    Unprocessed,
}

impl fmt::Display for BatchReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Build(_) => f.write_str("batch read request invalid"),
            Self::Read(_) => f.write_str("batch read failed"),
            Self::Unprocessed => f.write_str("batch read left unprocessed keys after retries"),
        }
    }
}

impl std::error::Error for BatchReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Build(error) => Some(error),
            Self::Read(error) => Some(error.as_ref()),
            Self::Unprocessed => None,
        }
    }
}

/// The rows under `keys` that exist in `table` as `client` sees it, at most
/// a hundred keys per call (DynamoDB's own cap). No keys is no read.
pub async fn batch_get(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
) -> Result<Vec<Item>, BatchReadError> {
    read(client, table, keys, BatchConsistency::Eventual).await
}

/// [`batch_get`] with strongly consistent reads: every row a write finished
/// before the call is in the answer. Unprocessed keys come back with the
/// request's own settings, so their retries read strongly too.
pub async fn batch_get_strong(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
) -> Result<Vec<Item>, BatchReadError> {
    read(client, table, keys, BatchConsistency::Strong).await
}

/// [`batch_get`] for a caller that can use part of an answer: each answer's
/// rows go into `rows` as it arrives, so they are the caller's even when the
/// read then fails, leaves keys unprocessed or is abandoned.
pub async fn batch_get_into(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
    rows: &mut Vec<Item>,
) -> Result<(), BatchReadError> {
    read_into(client, table, keys, BatchConsistency::Eventual, rows).await
}

/// Every row under `keys` that exists, read eventually consistent, for a
/// read that must not end short of them however large the rows are. A row
/// written moments ago may be missing from the answer: a caller that must
/// know such a row asks for the keys missing here again with
/// [`batch_get_all_strong`]. Otherwise as that function: at most a hundred
/// keys, no keys is no read, and unprocessed keys and throttles are handled
/// the same way.
pub async fn batch_get_all(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
    policy: RetryPolicy,
) -> Result<Vec<Item>, BatchReadError> {
    read_all(
        client,
        table,
        keys,
        BatchRead {
            policy,
            consistency: BatchConsistency::Eventual,
        },
        |_, _| {},
    )
    .await
}

/// Every row under `keys` that exists, read strongly, for a read that must
/// not end short of them however large the rows are. At most a hundred keys
/// (DynamoDB's own cap); no keys is no read.
///
/// The rows of every answer are kept, and only the keys still outstanding
/// are asked for again:
///
/// - An answer that leaves fewer keys outstanding than it was asked for is
///   progress. The next request follows at once and nothing is counted
///   against `policy`: the answer was full, the table was not slow.
/// - An answer that leaves every key outstanding, or a request refused
///   whole for its rate, brought nothing. It is waited out as `policy` says,
///   and the read ends with the last of `policy.attempts` of them:
///   [`BatchReadError::Unprocessed`], or the throttle as
///   [`BatchReadError::Read`]. They are counted over the whole read, so
///   progress in between does not start the count again.
///
/// What is outstanding only ever shrinks, so the requests are bounded by
/// the keys plus the policy's attempts: each one shortens it or is counted.
pub async fn batch_get_all_strong(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
    policy: RetryPolicy,
) -> Result<Vec<Item>, BatchReadError> {
    read_all(
        client,
        table,
        keys,
        BatchRead {
            policy,
            consistency: BatchConsistency::Strong,
        },
        |_, _| {},
    )
    .await
}

/// Consistency and bounded retry policy for a complete batch read.
#[derive(Clone, Copy)]
pub struct BatchRead {
    pub policy: RetryPolicy,
    pub consistency: BatchConsistency,
}

/// Reads every key with the chosen consistency and observes each batch request.
pub async fn batch_get_all_measured(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
    options: BatchRead,
    observe: impl FnMut(usize, Option<f64>),
) -> Result<Vec<Item>, BatchReadError> {
    read_all(client, table, keys, options, observe).await
}

async fn read_all(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
    options: BatchRead,
    mut observe: impl FnMut(usize, Option<f64>),
) -> Result<Vec<Item>, BatchReadError> {
    let BatchRead {
        policy,
        consistency,
    } = options;
    let mut outstanding = keys;
    let mut rows = Vec::new();
    let mut brought_nothing = 0;
    while !outstanding.is_empty() {
        let result = answer(client, table, outstanding.clone(), consistency).await;
        observe(
            outstanding.len(),
            result
                .as_ref()
                .ok()
                .and_then(|answer| answer.capacity_units),
        );
        let stopped = match result {
            Ok(BatchAnswer { found, left, .. }) => {
                rows.extend(found);
                if left.len() < outstanding.len() {
                    outstanding = left;
                    continue;
                }
                BatchReadError::Unprocessed
            }
            Err(BatchReadError::Read(error)) if crate::throttled(&error) => {
                BatchReadError::Read(error)
            }
            Err(error) => return Err(error),
        };
        brought_nothing += 1;
        if brought_nothing >= policy.attempts.max(1) {
            return Err(stopped);
        }
        tokio::time::sleep(policy.delay(brought_nothing - 1)).await;
    }
    Ok(rows)
}

struct BatchAnswer {
    found: Vec<Item>,
    left: Vec<Item>,
    capacity_units: Option<f64>,
}

/// One `BatchGetItem` for `keys`: the rows it returned and the keys it left
/// unprocessed. An eventually consistent one sends no consistency flag, the
/// table's default.
async fn answer(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
    freshness: BatchConsistency,
) -> Result<BatchAnswer, BatchReadError> {
    let asked = KeysAndAttributes::builder()
        .set_keys(Some(keys))
        .set_consistent_read((freshness == BatchConsistency::Strong).then_some(true))
        .build()
        .map_err(BatchReadError::Build)?;
    let out = client
        .batch_get_item()
        .request_items(table, asked)
        .return_consumed_capacity(ReturnConsumedCapacity::Total)
        .send()
        .await
        .map_err(|error| BatchReadError::Read(Box::new(error)))?;
    let found = out
        .responses()
        .and_then(|all| all.get(table))
        .cloned()
        .unwrap_or_default();
    let left = out
        .unprocessed_keys()
        .and_then(|all| all.get(table))
        .map(|unprocessed| unprocessed.keys().to_vec())
        .unwrap_or_default();
    let capacity_units = out
        .consumed_capacity()
        .iter()
        .find(|capacity| capacity.table_name() == Some(table))
        .and_then(|capacity| capacity.capacity_units());
    Ok(BatchAnswer {
        found,
        left,
        capacity_units,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BatchConsistency {
    Eventual,
    Strong,
}

async fn read(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
    freshness: BatchConsistency,
) -> Result<Vec<Item>, BatchReadError> {
    let mut items = Vec::new();
    read_into(client, table, keys, freshness, &mut items).await?;
    Ok(items)
}

/// [`read`], pushing each answer's rows into `items` as it arrives.
async fn read_into(
    client: &Client,
    table: &str,
    keys: Vec<Item>,
    freshness: BatchConsistency,
    items: &mut Vec<Item>,
) -> Result<(), BatchReadError> {
    if keys.is_empty() {
        return Ok(());
    }
    let attributes = KeysAndAttributes::builder()
        .set_keys(Some(keys))
        .set_consistent_read((freshness == BatchConsistency::Strong).then_some(true))
        .build()
        .map_err(BatchReadError::Build)?;
    let mut pending = HashMap::from([(table.to_owned(), attributes)]);
    for attempt in 0..=UNPROCESSED_RETRIES {
        let out = client
            .batch_get_item()
            .set_request_items(Some(pending))
            .return_consumed_capacity(ReturnConsumedCapacity::Total)
            .send()
            .await
            .map_err(|error| BatchReadError::Read(Box::new(error)))?;
        if let Some(found) = out.responses().and_then(|all| all.get(table)) {
            items.extend(found.iter().cloned());
        }
        pending = out.unprocessed_keys().cloned().unwrap_or_default();
        if pending.values().all(|value| value.keys().is_empty()) {
            return Ok(());
        }
        if attempt == UNPROCESSED_RETRIES {
            return Err(BatchReadError::Unprocessed);
        }
    }
    Err(BatchReadError::Unprocessed)
}
