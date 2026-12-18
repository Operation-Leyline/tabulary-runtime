//! What a failed DynamoDB write means, decided before anything turns it
//! into text.
//!
//! A refused write says *why*, and the why is the whole protocol: a failed
//! condition is a fact about the data the caller must act on, contention,
//! a momentary throttle or an earlier send still in progress goes away on
//! its own, and everything else is a fault. Classify using the SDK's typed
//! variants so callers can act on a failed condition without confusing it
//! with contention. A transport diagnostic can contain the same words as
//! a modeled refusal.
//!
//! A request prepared by `tabulary` arrives already classified into its
//! `FailureKind`, from the same typed variants; [`WriteFailure::of_kind`]
//! and [`WriteFailure::of_cancellation`] give it the same meaning here.

use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::batch_get_item::BatchGetItemError;
use aws_sdk_dynamodb::operation::batch_write_item::BatchWriteItemError;
use aws_sdk_dynamodb::operation::delete_item::DeleteItemError;
use aws_sdk_dynamodb::operation::get_item::GetItemError;
use aws_sdk_dynamodb::operation::put_item::PutItemError;
use aws_sdk_dynamodb::operation::query::QueryError;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use tabulary::{Cancellation, FailureKind, ReasonCompleteness, WriteError};

/// An error's text with its cause chain, `a: b: c`. An SDK error displays
/// as only "service error"; the part that says which one (AccessDenied,
/// ConditionalCheckFailed, a throttle) is sources down. Use it wherever an
/// unclassified failure of any AWS call becomes a string.
pub fn cause(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(inner) = source {
        text.push_str(": ");
        text.push_str(&inner.to_string());
        source = inner.source();
    }
    text
}

/// One transaction item's cancellation reason (`CancellationReason.Code`),
/// parsed once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason<'a> {
    /// The item did not fail; the SDK spells it `"None"` or omits the code.
    Passed,
    /// The item's condition expression was false.
    ConditionFailed,
    /// Another transaction was mid-write on the item.
    Conflict,
    /// The table was momentarily over capacity.
    Throttled,
    /// Validation, item-collection size, or a code this crate does not
    /// know: a fault, never retried.
    Other(&'a str),
}

impl<'a> Reason<'a> {
    pub fn of_code(code: Option<&'a str>) -> Self {
        match code {
            None | Some("None") => Self::Passed,
            Some("ConditionalCheckFailed") => Self::ConditionFailed,
            Some("TransactionConflict") => Self::Conflict,
            Some("ThrottlingError" | "ProvisionedThroughputExceeded") => Self::Throttled,
            Some(code) => Self::Other(code),
        }
    }

    /// Says nothing about the data and clears on its own within
    /// milliseconds.
    pub fn is_transient(self) -> bool {
        matches!(self, Self::Conflict | Self::Throttled)
    }
}

/// The per-item reasons of a cancelled transaction, in request order, or
/// `None` when the failure is not a cancellation at all (a transport
/// failure, a validation fault, a missing table).
pub fn cancellation_reasons(error: Option<&TransactWriteItemsError>) -> Option<Vec<Reason<'_>>> {
    match error {
        Some(TransactWriteItemsError::TransactionCanceledException(cancelled)) => Some(
            cancelled
                .cancellation_reasons()
                .iter()
                .map(|reason| Reason::of_code(reason.code()))
                .collect(),
        ),
        _ => None,
    }
}

/// What a failed write means: the one classification every caller
/// matches on, for a transaction and a single-item write alike.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteFailure {
    /// At least one condition failed; the positions of the failing items
    /// in the request (a single-item write is position 0), so a caller
    /// composing several guards can name the one that refused. A
    /// condition failure wins over a transient reason on another item:
    /// the refusal is a fact, the conflict is noise.
    ConditionFailed(Vec<usize>),
    /// Every reason is transient (contention or a throttle). Nothing was
    /// written. Retry with backoff.
    Conflict,
    /// `TransactionInProgressException`: an earlier send under the same
    /// `ClientRequestToken` (the SDK's own retry reuses it) is still being
    /// committed. Unlike a conflict, the outcome is unknown and the writes
    /// may yet land, so a caller must not undo or report them as refused.
    /// Only a resend of the same request under the same token learns how it
    /// ended.
    InProgress,
    /// A fault: not a refusal, not transient, or a cancellation that
    /// reported no reason.
    Other,
}

impl WriteFailure {
    /// A `TransactWriteItems` failure.
    pub fn classify<R>(error: &SdkError<TransactWriteItemsError, R>) -> Self {
        Self::of_transaction(error.as_service_error())
    }

    /// A transaction's modelled error; `None` is a transport failure.
    pub fn of_transaction(error: Option<&TransactWriteItemsError>) -> Self {
        match error {
            Some(TransactWriteItemsError::TransactionInProgressException(_)) => Self::InProgress,
            error => cancellation_reasons(error).map_or(Self::Other, Self::of_reasons),
        }
    }

    /// Whether the failure clears on its own, so the request may be repeated:
    /// contention, or an earlier send still in progress.
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Conflict | Self::InProgress)
    }

    /// The classification over one reason per request item, in order.
    pub fn of_reasons<'a>(reasons: impl IntoIterator<Item = Reason<'a>>) -> Self {
        let mut failed = Vec::new();
        let mut transient = 0usize;
        let mut other = 0usize;
        for (position, reason) in reasons.into_iter().enumerate() {
            match reason {
                Reason::Passed => {}
                Reason::ConditionFailed => failed.push(position),
                reason if reason.is_transient() => transient += 1,
                _ => other += 1,
            }
        }
        if !failed.is_empty() {
            Self::ConditionFailed(failed)
        } else if transient > 0 && other == 0 {
            Self::Conflict
        } else {
            Self::Other
        }
    }

    /// A conditional `UpdateItem`, `PutItem` or `DeleteItem` failure.
    pub fn of_write<E: ConditionalWrite, R>(error: &SdkError<E, R>) -> Self {
        match error.as_service_error() {
            Some(e) if e.condition_failed() => Self::ConditionFailed(vec![0]),
            Some(e) if e.transaction_conflict() || e.throttled() => Self::Conflict,
            _ => Self::Other,
        }
    }
}

/// The same classification for a request prepared by `tabulary`, which
/// classifies a refusal into its own [`FailureKind`] from the SDK's typed
/// variants (never a message) and leaves its meaning to the caller.
impl WriteFailure {
    /// A single write's refusal kind. A replicated-write conflict is the
    /// multi-region form of a transaction conflict: another writer held the
    /// item, which says nothing about the data.
    pub fn of_kind(kind: &FailureKind) -> Self {
        match kind {
            FailureKind::ConditionFailed => Self::ConditionFailed(vec![0]),
            FailureKind::TransactionConflict
            | FailureKind::ReplicatedWriteConflict
            | FailureKind::ProvisionedThroughputExceeded
            | FailureKind::Throttled
            | FailureKind::RequestLimitExceeded => Self::Conflict,
            _ => Self::Other,
        }
    }

    /// A typed single write's failure. A committed write whose returned row
    /// failed to decode is a fault, not a refusal: it must not be retried.
    pub fn of_typed_write<R, E>(error: &WriteError<R, E>) -> Self {
        match error {
            WriteError::Refused { failure, .. } => Self::of_kind(&failure.kind),
            _ => Self::Other,
        }
    }

    /// A typed transaction's cancellation, over the same per-item reason
    /// codes as [`Self::of_transaction`]. A reason vector that is missing or
    /// does not line up with the request cannot name a refusing item, so it
    /// is a fault rather than a guess.
    pub fn of_cancellation<C>(cancellation: &Cancellation<C>) -> Self {
        match (cancellation.completeness, cancellation.raw_reasons()) {
            (ReasonCompleteness::Complete, Some(reasons)) => {
                Self::of_reasons(reasons.iter().map(|reason| Reason::of_code(reason.code())))
            }
            _ => Self::Other,
        }
    }
}

/// A single-item write whose condition can refuse it. Each SDK operation
/// models the failure as its own enum, so the shared classification needs
/// this bridge rather than a common supertrait.
pub trait ConditionalWrite {
    /// The write's own condition expression was false.
    fn condition_failed(&self) -> bool;
    /// A transaction elsewhere held the item while this write ran.
    fn transaction_conflict(&self) -> bool;
    /// The table or account was over its request rate after the SDK's own
    /// retries.
    fn throttled(&self) -> bool;
}

macro_rules! conditional_write {
    ($($error:ty),*) => {$(
        impl ConditionalWrite for $error {
            fn condition_failed(&self) -> bool {
                self.is_conditional_check_failed_exception()
            }
            fn transaction_conflict(&self) -> bool {
                self.is_transaction_conflict_exception()
            }
            fn throttled(&self) -> bool {
                self.is_provisioned_throughput_exceeded_exception()
                    || self.is_request_limit_exceeded()
                    || self.is_throttling_exception()
            }
        }
    )*};
}

conditional_write!(UpdateItemError, PutItemError, DeleteItemError);

/// A call the table or partition refused for its request rate, after the
/// SDK's own retries. It says nothing about the data and clears on its own,
/// so a caller retries it within a bound and then tells its caller to.
pub trait Throttle {
    fn is_throttle(&self) -> bool;
}

macro_rules! throttle {
    ($($error:ty),*) => {$(
        impl Throttle for $error {
            fn is_throttle(&self) -> bool {
                self.is_provisioned_throughput_exceeded_exception()
                    || self.is_request_limit_exceeded()
                    || self.is_throttling_exception()
            }
        }
    )*};
}

throttle!(
    BatchGetItemError,
    BatchWriteItemError,
    QueryError,
    PutItemError,
    UpdateItemError,
    GetItemError,
    DeleteItemError
);

/// Whether `error` is a throttle ([`Throttle`]), and not a refusal or a fault.
pub fn throttled<E: Throttle, R>(error: &SdkError<E, R>) -> bool {
    error.as_service_error().is_some_and(E::is_throttle)
}

/// `Ok(None)` when the write's condition refused it — someone else got
/// there first, or the row moved on, which for most writers means
/// "nothing to do"; every other failure is still the caller's.
pub fn ignore_conditional<T, E: ConditionalWrite, R>(
    result: Result<T, SdkError<E, R>>,
) -> Result<Option<T>, SdkError<E, R>> {
    match result {
        Ok(output) => Ok(Some(output)),
        Err(error) if error.as_service_error().is_some_and(E::condition_failed) => Ok(None),
        Err(error) => Err(error),
    }
}

/// [`ignore_conditional`] for a typed write: `Ok(None)` when its condition
/// refused it, every other failure still the caller's (boxed: tabulary's
/// error carries the refused row and the SDK error inline).
pub fn ignore_failed_condition<T, R, E>(
    result: Result<T, WriteError<R, E>>,
) -> Result<Option<T>, Box<WriteError<R, E>>> {
    match result {
        Ok(output) => Ok(Some(output)),
        Err(WriteError::Refused { failure, .. })
            if failure.kind == FailureKind::ConditionFailed =>
        {
            Ok(None)
        }
        Err(error) => Err(Box::new(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_dynamodb::types::CancellationReason;
    use aws_sdk_dynamodb::types::error::{
        ConditionalCheckFailedException, IdempotentParameterMismatchException, InternalServerError,
        ProvisionedThroughputExceededException, ResourceNotFoundException, ThrottlingException,
        TransactionCanceledException, TransactionConflictException, TransactionInProgressException,
    };

    #[test]
    fn a_cause_names_the_error_under_the_sdk_summary() {
        #[derive(Debug)]
        struct Outer(std::io::Error);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("service error")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let text = cause(&Outer(std::io::Error::other(
            "ProvisionedThroughputExceeded",
        )));
        assert_eq!(text, "service error: ProvisionedThroughputExceeded");
    }

    fn cancelled(codes: &[&str]) -> TransactWriteItemsError {
        let mut exception = TransactionCanceledException::builder();
        for code in codes {
            exception =
                exception.cancellation_reasons(CancellationReason::builder().code(*code).build());
        }
        TransactWriteItemsError::TransactionCanceledException(exception.build())
    }

    fn classify(error: &TransactWriteItemsError) -> WriteFailure {
        WriteFailure::of_transaction(Some(error))
    }

    fn service<E>(error: E) -> SdkError<E, ()> {
        SdkError::service_error(error, ())
    }

    #[test]
    fn a_failed_condition_names_its_items_and_outranks_a_conflict() {
        assert_eq!(
            classify(&cancelled(&["None", "ConditionalCheckFailed", "None"])),
            WriteFailure::ConditionFailed(vec![1])
        );
        assert_eq!(
            classify(&cancelled(&[
                "ConditionalCheckFailed",
                "TransactionConflict",
                "ConditionalCheckFailed"
            ])),
            WriteFailure::ConditionFailed(vec![0, 2])
        );
    }

    #[test]
    fn only_all_transient_reasons_are_a_conflict() {
        assert_eq!(
            classify(&cancelled(&["TransactionConflict", "None"])),
            WriteFailure::Conflict
        );
        assert_eq!(
            classify(&cancelled(&[
                "ThrottlingError",
                "ProvisionedThroughputExceeded"
            ])),
            WriteFailure::Conflict
        );
        assert_eq!(
            classify(&cancelled(&["TransactionConflict", "ValidationError"])),
            WriteFailure::Other
        );
    }

    #[test]
    fn unexplained_cancellations_and_other_errors_are_faults() {
        assert_eq!(classify(&cancelled(&["None", "None"])), WriteFailure::Other);
        assert_eq!(classify(&cancelled(&[])), WriteFailure::Other);
        assert_eq!(
            classify(&cancelled(&["ItemCollectionSizeLimitExceeded"])),
            WriteFailure::Other
        );
        let missing = TransactWriteItemsError::ResourceNotFoundException(
            ResourceNotFoundException::builder().build(),
        );
        assert_eq!(classify(&missing), WriteFailure::Other);
        assert_eq!(WriteFailure::of_transaction(None), WriteFailure::Other);
        assert_eq!(
            WriteFailure::classify(&service(cancelled(&["TransactionConflict"]))),
            WriteFailure::Conflict
        );
    }

    #[test]
    fn a_transaction_still_in_progress_is_transient_but_not_a_conflict() {
        let running = TransactWriteItemsError::TransactionInProgressException(
            TransactionInProgressException::builder().build(),
        );
        assert_eq!(classify(&running), WriteFailure::InProgress);
        assert!(WriteFailure::InProgress.is_transient());
        assert!(WriteFailure::Conflict.is_transient());
        assert_eq!(
            WriteFailure::classify(&service(running)),
            WriteFailure::InProgress
        );
        assert!(!WriteFailure::Other.is_transient());
        assert!(!WriteFailure::ConditionFailed(vec![0]).is_transient());
    }

    /// A token reused for a changed request never succeeds on a resend, and
    /// the in-progress words in a message are not the typed variant.
    #[test]
    fn a_mismatched_token_is_a_fault() {
        let mismatch = TransactWriteItemsError::IdempotentParameterMismatchException(
            IdempotentParameterMismatchException::builder()
                .message("TransactionInProgressException")
                .build(),
        );
        assert_eq!(classify(&mismatch), WriteFailure::Other);
    }

    #[test]
    fn a_cancellation_is_a_typed_variant_not_a_message() {
        let outage = TransactWriteItemsError::InternalServerError(
            InternalServerError::builder()
                .message("TransactionCanceledException: ConditionalCheckFailed")
                .build(),
        );
        assert_eq!(cancellation_reasons(Some(&outage)), None);
        assert_eq!(classify(&outage), WriteFailure::Other);
        assert_eq!(cancellation_reasons(None), None);
        assert_eq!(cancellation_reasons(Some(&cancelled(&[]))), Some(vec![]));
    }

    #[test]
    fn reasons_keep_request_order_and_read_none_as_passed() {
        let error = cancelled(&[
            "None",
            "ConditionalCheckFailed",
            "TransactionConflict",
            "ThrottlingError",
            "ValidationError",
        ]);
        assert_eq!(
            cancellation_reasons(Some(&error)),
            Some(vec![
                Reason::Passed,
                Reason::ConditionFailed,
                Reason::Conflict,
                Reason::Throttled,
                Reason::Other("ValidationError"),
            ])
        );
        assert_eq!(Reason::of_code(None), Reason::Passed);
    }

    #[test]
    fn a_single_item_write_classifies_like_a_one_item_transaction() {
        let refused = service(UpdateItemError::ConditionalCheckFailedException(
            ConditionalCheckFailedException::builder().build(),
        ));
        assert_eq!(
            WriteFailure::of_write(&refused),
            WriteFailure::ConditionFailed(vec![0])
        );
        let contended = service(PutItemError::TransactionConflictException(
            TransactionConflictException::builder().build(),
        ));
        assert_eq!(WriteFailure::of_write(&contended), WriteFailure::Conflict);
        let throttled = service(DeleteItemError::ProvisionedThroughputExceededException(
            ProvisionedThroughputExceededException::builder().build(),
        ));
        assert_eq!(WriteFailure::of_write(&throttled), WriteFailure::Conflict);
        let outage = service(UpdateItemError::InternalServerError(
            InternalServerError::builder()
                .message("ConditionalCheckFailedException")
                .build(),
        ));
        assert_eq!(WriteFailure::of_write(&outage), WriteFailure::Other);
        assert!(!outage.as_service_error().unwrap().condition_failed());
    }

    #[test]
    fn a_throttle_is_told_from_a_fault_and_from_a_refused_condition() {
        let over_rate = service(QueryError::ProvisionedThroughputExceededException(
            ProvisionedThroughputExceededException::builder().build(),
        ));
        assert!(throttled(&over_rate));
        let refused = service(PutItemError::ConditionalCheckFailedException(
            ConditionalCheckFailedException::builder().build(),
        ));
        assert!(!throttled(&refused));
        let outage = service(QueryError::InternalServerError(
            InternalServerError::builder()
                .message("ThrottlingException")
                .build(),
        ));
        assert!(
            !throttled(&outage),
            "the word in a message is not a throttle"
        );
    }

    #[test]
    fn a_batch_write_throttled_whole_is_a_throttle_and_a_missing_table_is_not() {
        let throttle = service(BatchWriteItemError::ThrottlingException(
            ThrottlingException::builder().build(),
        ));
        assert!(throttled(&throttle));
        let missing = service(BatchWriteItemError::ResourceNotFoundException(
            ResourceNotFoundException::builder().build(),
        ));
        assert!(!throttled(&missing));
    }

    #[test]
    fn a_refused_condition_is_nothing_to_do() {
        let refused: Result<u8, _> =
            Err(service(UpdateItemError::ConditionalCheckFailedException(
                ConditionalCheckFailedException::builder().build(),
            )));
        assert!(matches!(ignore_conditional(refused), Ok(None)));
        let written: Result<u8, SdkError<UpdateItemError, ()>> = Ok(7);
        assert!(matches!(ignore_conditional(written), Ok(Some(7))));
    }

    #[test]
    fn every_other_failure_stays_a_failure() {
        let other: Result<u8, _> = Err(service(UpdateItemError::unhandled("throttled")));
        assert!(ignore_conditional(other).is_err());
        let contended: Result<u8, _> = Err(service(UpdateItemError::TransactionConflictException(
            TransactionConflictException::builder().build(),
        )));
        assert!(ignore_conditional(contended).is_err());
    }

    /// A one-attribute row, so a typed write has a record to refuse.
    #[derive(Debug, tabulary::Record)]
    #[tabulary(rename_all = "camelCase")]
    struct Row {
        #[tabulary(partition_key)]
        pk: String,
    }

    fn typed(error: UpdateItemError) -> WriteError<Row, UpdateItemError> {
        use aws_sdk_dynamodb::config::http::HttpResponse;
        use aws_smithy_types::body::SdkBody;
        let response = HttpResponse::new(400.try_into().unwrap(), SdkBody::empty());
        WriteError::<Row, UpdateItemError>::from_sdk(
            SdkError::service_error(error, response),
            tabulary::OldItemMode::None,
        )
    }

    /// tabulary's refusal kinds mean what the SDK variants they come from
    /// mean through [`WriteFailure::of_write`].
    #[test]
    fn a_typed_write_classifies_like_a_raw_one() {
        let cases: [(fn() -> UpdateItemError, WriteFailure); 5] = [
            (
                || {
                    UpdateItemError::ConditionalCheckFailedException(
                        ConditionalCheckFailedException::builder().build(),
                    )
                },
                WriteFailure::ConditionFailed(vec![0]),
            ),
            (
                || {
                    UpdateItemError::TransactionConflictException(
                        TransactionConflictException::builder().build(),
                    )
                },
                WriteFailure::Conflict,
            ),
            (
                || {
                    UpdateItemError::ProvisionedThroughputExceededException(
                        ProvisionedThroughputExceededException::builder().build(),
                    )
                },
                WriteFailure::Conflict,
            ),
            (
                || UpdateItemError::ThrottlingException(ThrottlingException::builder().build()),
                WriteFailure::Conflict,
            ),
            (
                || {
                    UpdateItemError::InternalServerError(
                        InternalServerError::builder()
                            .message("ConditionalCheckFailedException")
                            .build(),
                    )
                },
                WriteFailure::Other,
            ),
        ];
        for (error, meaning) in cases {
            assert_eq!(WriteFailure::of_write(&service(error())), meaning);
            assert_eq!(WriteFailure::of_typed_write(&typed(error())), meaning);
        }
    }

    #[test]
    fn a_replicated_write_conflict_is_contention_and_a_validation_fault_is_not() {
        assert_eq!(
            WriteFailure::of_kind(&FailureKind::ReplicatedWriteConflict),
            WriteFailure::Conflict
        );
        assert_eq!(
            WriteFailure::of_kind(&FailureKind::RequestLimitExceeded),
            WriteFailure::Conflict
        );
        for fault in [
            FailureKind::Validation,
            FailureKind::ItemCollectionSizeLimitExceeded,
            FailureKind::NoFailureReported,
            FailureKind::Unavailable,
            FailureKind::UnknownServiceCode("Novel".into()),
        ] {
            assert_eq!(
                WriteFailure::of_kind(&fault),
                WriteFailure::Other,
                "{fault:?}"
            );
        }
    }

    #[test]
    fn a_typed_refused_condition_is_nothing_to_do_and_the_rest_stay_failures() {
        let refused: Result<u8, _> = Err(typed(UpdateItemError::ConditionalCheckFailedException(
            ConditionalCheckFailedException::builder().build(),
        )));
        assert!(matches!(ignore_failed_condition(refused), Ok(None)));
        let written: Result<u8, WriteError<Row, UpdateItemError>> = Ok(7);
        assert!(matches!(ignore_failed_condition(written), Ok(Some(7))));
        let contended: Result<u8, _> = Err(typed(UpdateItemError::TransactionConflictException(
            TransactionConflictException::builder().build(),
        )));
        let error = ignore_failed_condition(contended).unwrap_err();
        assert_eq!(WriteFailure::of_typed_write(&error), WriteFailure::Conflict);
    }

    /// A typed transaction's cancellation reads the same reason codes as a
    /// raw one, and one whose reasons do not line up with the request is a
    /// fault: it cannot say which item refused.
    #[test]
    fn a_typed_cancellation_classifies_its_reasons_and_refuses_to_guess() {
        use aws_sdk_dynamodb::config::http::HttpResponse;
        use aws_smithy_types::body::SdkBody;
        let table = tabulary::Table::<Row>::new("t").unwrap();
        let (a, b) = (Row { pk: "a".into() }, Row { pk: "b".into() });
        let request = tabulary::transaction((
            table.put(&a).into_tx().unwrap(),
            table.put(&b).into_tx().unwrap(),
        ))
        .build()
        .unwrap();
        let classify = |codes: &[&str]| {
            let response = HttpResponse::new(400.try_into().unwrap(), SdkBody::empty());
            let error = request
                .decode(Err(SdkError::service_error(cancelled(codes), response)))
                .unwrap_err();
            let tabulary::TxError::Cancelled(cancellation) = error else {
                panic!("a cancellation decodes as one");
            };
            WriteFailure::of_cancellation(&cancellation)
        };
        assert_eq!(
            classify(&["None", "ConditionalCheckFailed"]),
            WriteFailure::ConditionFailed(vec![1])
        );
        assert_eq!(
            classify(&["TransactionConflict", "None"]),
            WriteFailure::Conflict
        );
        assert_eq!(classify(&["TransactionConflict"]), WriteFailure::Other);
        assert_eq!(classify(&[]), WriteFailure::Other);
    }
}
