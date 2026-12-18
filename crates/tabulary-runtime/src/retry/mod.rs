//! The one retry policy for transient transaction failures.
//!
//! The SDK already retries throttles and transport faults underneath; a
//! cancelled `TransactWriteItems` it does not, because only the
//! cancellation reasons say whether a retry can help. One still in
//! progress it retries as a throttle, a few times, and then gives up. This
//! layer reads both through [`WriteFailure`] and retries only the
//! transient ones. Every send of one transaction carries
//! one `ClientRequestToken`: the SDK mints a new one per `send` when the
//! request has none, and a resend under a new token is a second
//! transaction, which meets the first one's writes instead of its answer.
//! Requests prepared by `tabulary` retry under the same rule
//! ([`retry_typed_write`], [`retry_typed_transaction`]); tabulary itself
//! retries nothing.

use std::future::Future;
use std::time::Duration;

use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::transact_write_items::builders::TransactWriteItemsFluentBuilder;
use aws_sdk_dynamodb::operation::transact_write_items::{
    TransactWriteItemsError, TransactWriteItemsOutput,
};

use tabulary::{TxError, TxResult, WriteError};

use crate::failure::{ConditionalWrite, WriteFailure, cause};

/// How many times a transient cancellation is retried, and how long
/// each wait is: exponential from `base`, capped, with jitter of up to
/// the step so independent lanes retrying the same blip spread out.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// Attempts in total, including the first.
    pub attempts: u32,
    pub base: Duration,
    pub cap: Duration,
}

impl RetryPolicy {
    /// Low-latency preset for short bursts of contention on one item.
    pub const DIRECTORY: Self = Self {
        attempts: 8,
        base: Duration::from_millis(5),
        cap: Duration::from_millis(100),
    };
    /// Moderate backoff for concurrent writers that share a guarded receipt.
    pub const RECEIPTS: Self = Self {
        attempts: 6,
        base: Duration::from_millis(10),
        cap: Duration::from_millis(320),
    };
    /// The moderate backoff also suits updates to shared version history.
    pub const HISTORY: Self = Self::RECEIPTS;
    /// Longer backoff for batch consumers that update a heavily shared ledger.
    pub const LEDGER: Self = Self {
        attempts: 8,
        base: Duration::from_millis(20),
        cap: Duration::from_millis(1_000),
    };

    /// Exponential wait plus jitter smaller than the capped step.
    pub fn delay(&self, attempt: u32) -> Duration {
        self.delay_with_entropy(attempt, uuid::Uuid::new_v4().as_u128())
    }

    fn delay_with_entropy(&self, attempt: u32, entropy: u128) -> Duration {
        let step = self
            .base
            .checked_mul(1 << attempt.min(16))
            .unwrap_or(self.cap)
            .min(self.cap);
        let jitter_ms = entropy % step.as_millis().max(1);
        let jitter = Duration::new(
            u64::try_from(jitter_ms / 1_000).expect("jitter is shorter than the step"),
            (jitter_ms % 1_000) as u32 * 1_000_000,
        );
        step.saturating_add(jitter)
    }
}

/// How many answers that a transaction is still in progress one request
/// takes before its sender gives up. Each already carries the SDK's own
/// retries (three sends, up to one and then two seconds apart), so counting them separately
/// keeps contention retries from multiplying the unknown-outcome wait.
pub const IN_PROGRESS_ATTEMPTS: u32 = 3;

/// The in-progress answers one request may still be resent after, within
/// its policy's attempts: [`IN_PROGRESS_ATTEMPTS`].
#[derive(Debug, Default)]
pub struct InProgressBudget {
    answers: u32,
}

impl InProgressBudget {
    /// Whether to resend after `failure`: a conflict always, an in-progress
    /// answer while the budget lasts, anything else never.
    pub fn allows(&mut self, failure: &WriteFailure) -> bool {
        if *failure != WriteFailure::InProgress {
            return failure.is_transient();
        }
        self.answers += 1;
        self.answers < IN_PROGRESS_ATTEMPTS
    }
}

/// Why [`transact_with_retry`] gave up.
#[derive(Debug)]
pub enum TransactError {
    /// Positions of the items whose conditions failed.
    ConditionFailed(Vec<usize>),
    /// Transient failures through every attempt; the last one. When that
    /// is [`WriteFailure::InProgress`] ([`Self::may_have_committed`]) the
    /// transaction may yet commit.
    Exhausted {
        attempts: u32,
        last: SdkError<TransactWriteItemsError>,
    },
    /// A fault: neither a refusal nor a transient.
    Other(SdkError<TransactWriteItemsError>),
}

impl std::fmt::Display for TransactError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConditionFailed(items) => write!(f, "transaction condition failed at {items:?}"),
            Self::Exhausted { attempts, last } => write!(
                f,
                "transaction did not settle within {attempts} attempts: {}",
                cause(last)
            ),
            Self::Other(error) => f.write_str(&cause(error)),
        }
    }
}

impl std::error::Error for TransactError {}

impl TransactError {
    /// Whether the retries gave up on a transaction DynamoDB was still
    /// committing, so a caller must not treat its writes as absent.
    pub fn may_have_committed(&self) -> bool {
        matches!(self, Self::Exhausted { last, .. }
            if WriteFailure::classify(last) == WriteFailure::InProgress)
    }

    /// The classification of a transaction's final failure, after
    /// `attempts` sends, for a caller that composed its own retry around
    /// [`retry_conflicts`].
    pub fn classify(error: SdkError<TransactWriteItemsError>, attempts: u32) -> Self {
        match WriteFailure::classify(&error) {
            WriteFailure::ConditionFailed(items) => Self::ConditionFailed(items),
            WriteFailure::Conflict | WriteFailure::InProgress => Self::Exhausted {
                attempts,
                last: error,
            },
            WriteFailure::Other => Self::Other(error),
        }
    }
}

/// Send a transaction, retrying transient failures under `policy` and
/// classifying the final one. `request` is the whole transaction (items,
/// capacity reporting); every attempt sends it unchanged, under the
/// idempotency token it carries or one minted here.
pub async fn transact_with_retry(
    policy: RetryPolicy,
    request: TransactWriteItemsFluentBuilder,
) -> Result<TransactWriteItemsOutput, TransactError> {
    let mut sends = 0;
    retry_conflicts_with(policy, request, |attempt, request| {
        sends = attempt + 1;
        request.send()
    })
    .await
    .map_err(|error| TransactError::classify(error, sends))
}

/// [`transact_with_retry`] without the classification: transient failures
/// are retried under `policy`, and the final failure is the SDK's own
/// error, for a caller that reads more of it than the classification (a
/// fence's position, a client token's settlement).
pub async fn retry_conflicts(
    policy: RetryPolicy,
    request: TransactWriteItemsFluentBuilder,
) -> Result<TransactWriteItemsOutput, SdkError<TransactWriteItemsError>> {
    retry_conflicts_with(policy, request, |_, request| request.send()).await
}

/// [`retry_conflicts`] for a caller that meters or logs each attempt:
/// `send` is given the attempt's number and the request to send, which it
/// must send as it is.
pub async fn retry_conflicts_with<F, Fut>(
    policy: RetryPolicy,
    request: TransactWriteItemsFluentBuilder,
    mut send: F,
) -> Result<TransactWriteItemsOutput, SdkError<TransactWriteItemsError>>
where
    F: FnMut(u32, TransactWriteItemsFluentBuilder) -> Fut,
    Fut: Future<Output = Result<TransactWriteItemsOutput, SdkError<TransactWriteItemsError>>>,
{
    let request = with_token(request);
    let mut running = InProgressBudget::default();
    retry_while(
        policy,
        |error| running.allows(&WriteFailure::classify(error)),
        |attempt| send(attempt, request.clone()),
    )
    .await
}

/// Send a transaction for a caller that does not retry a conflict: only a
/// send refused as still in progress is repeated, under `request`'s one
/// token, until it answers or `policy`'s attempts run out. The SDK's own
/// retry meets that refusal after a slow or lost response, so every
/// transaction needs this or [`retry_conflicts`].
pub async fn resend_in_progress(
    policy: RetryPolicy,
    request: TransactWriteItemsFluentBuilder,
) -> Result<TransactWriteItemsOutput, SdkError<TransactWriteItemsError>> {
    let request = with_token(request);
    let mut running = InProgressBudget::default();
    retry_while(
        policy,
        |error| {
            let failure = WriteFailure::classify(error);
            failure == WriteFailure::InProgress && running.allows(&failure)
        },
        |_| request.clone().send(),
    )
    .await
}

/// `request` under one idempotency token for all its attempts: its own when
/// it has one.
fn with_token(request: TransactWriteItemsFluentBuilder) -> TransactWriteItemsFluentBuilder {
    if request.get_client_request_token().is_some() {
        return request;
    }
    request.client_request_token(uuid::Uuid::new_v4().to_string())
}

/// The same retry for a single-item `UpdateItem`, `PutItem` or
/// `DeleteItem`. DynamoDB refuses such a write with
/// `TransactionConflictException` while a transaction holds the item, and
/// with a throttle when the table is over its rate; neither says anything
/// about the data, and the SDK's own retries do not cover the first. A
/// failed condition and every fault return at once, for the caller to
/// read with [`WriteFailure::of_write`] or [`crate::ignore_conditional`].
/// `send` builds and sends one attempt, so a retry re-sends only this
/// write and whatever the caller did before it is not repeated.
pub async fn retry_write<T, E, R, F, Fut>(policy: RetryPolicy, send: F) -> Result<T, SdkError<E, R>>
where
    E: ConditionalWrite,
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<T, SdkError<E, R>>>,
{
    retry_while(
        policy,
        |error| WriteFailure::of_write(error) == WriteFailure::Conflict,
        send,
    )
    .await
}

/// [`retry_write`] for a write prepared by `tabulary`: `send` applies the
/// prepared request to a fresh SDK call and decodes its result, so the
/// request is built once and only the send repeats.
pub async fn retry_typed_write<T, R, E, F, Fut>(
    policy: RetryPolicy,
    send: F,
) -> Result<T, WriteError<R, E>>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<T, WriteError<R, E>>>,
{
    retry_while(
        policy,
        |error| WriteFailure::of_typed_write(error) == WriteFailure::Conflict,
        send,
    )
    .await
}

/// [`retry_conflicts_with`] for a transaction prepared by `tabulary`,
/// keeping its typed cancellation reasons on the final failure. `request`
/// is the prepared transaction applied to a fresh SDK call; `send` sends
/// what it is given and decodes the answer.
pub async fn retry_typed_transaction<C, F, Fut>(
    policy: RetryPolicy,
    request: TransactWriteItemsFluentBuilder,
    mut send: F,
) -> Result<TxResult, TxError<C>>
where
    F: FnMut(u32, TransactWriteItemsFluentBuilder) -> Fut,
    Fut: Future<Output = Result<TxResult, TxError<C>>>,
{
    let request = with_token(request);
    let mut running = InProgressBudget::default();
    retry_while(
        policy,
        |error| match error {
            TxError::Cancelled(cancellation) => {
                WriteFailure::of_cancellation(cancellation) == WriteFailure::Conflict
            }
            // Only "still in progress" is resent: the SDK already retried
            // what is safe of a transport failure.
            other => {
                let failure = WriteFailure::classify(other.sdk_error());
                failure == WriteFailure::InProgress && running.allows(&failure)
            }
        },
        |attempt| send(attempt, request.clone()),
    )
    .await
}

async fn retry_while<T, E, F, Fut>(
    policy: RetryPolicy,
    mut transient: impl FnMut(&E) -> bool,
    mut send: F,
) -> Result<T, E>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let attempts = policy.attempts.max(1);
    let mut attempt = 0;
    loop {
        match send(attempt).await {
            Err(error) if attempt + 1 < attempts && transient(&error) => {
                tokio::time::sleep(policy.delay(attempt)).await;
                attempt += 1;
            }
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests;
