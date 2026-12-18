//! Bounded DynamoDB execution for SDK and tabulary requests.
//!
//! The runtime provides:
//!
//! - a [`stored_number`] codec for numbers whose stored spelling matters;
//! - what a failed write means ([`WriteFailure`], [`ConditionalWrite`],
//!   [`ignore_conditional`]), and the text of an unclassified one
//!   ([`cause`]);
//! - the retry of transient transaction failures, under one idempotency
//!   token ([`transact_with_retry`], [`RetryPolicy`]; [`resend_in_progress`]
//!   for a caller that keeps its conflicts), and of a single-item write
//!   refused by contention ([`retry_write`]);
//! - paging a `Query` or `Scan` to its end under a cap ([`collect_pages`]);
//! - reading a batch of rows by key without losing unprocessed ones
//!   ([`batch_get`], [`batch_get_strong`]), and without losing the rows a
//!   partial answer did return ([`batch_get_all`], [`batch_get_all_strong`]).
//!
//! The `tabulary` drivers apply the same rules to requests prepared from typed
//! records, conditions and cursors. They classify write failures
//! ([`WriteFailure::of_kind`], [`WriteFailure::of_cancellation`],
//! [`ignore_failed_condition`]), retry writes and transactions
//! ([`retry_typed_write`], [`retry_typed_transaction`]), and collect pages
//! ([`collect_cursor_pages`]). Table adapters own their key shapes and
//! decide what a refusal means to their callers.

mod batch;
mod failure;
#[cfg(feature = "crucible")]
pub mod idempotency;
mod paging;
mod retry;
pub mod stored_number;

pub use batch::{
    BatchConsistency, BatchRead, BatchReadError, batch_get, batch_get_all, batch_get_all_measured,
    batch_get_all_strong, batch_get_into, batch_get_strong,
};
pub use failure::{
    ConditionalWrite, Reason, Throttle, WriteFailure, cancellation_reasons, cause,
    ignore_conditional, ignore_failed_condition, throttled,
};
pub use paging::{Page, TooManyPages, collect_cursor_pages, collect_pages, next_page};
pub use retry::{
    IN_PROGRESS_ATTEMPTS, InProgressBudget, RetryPolicy, TransactError, resend_in_progress,
    retry_conflicts, retry_conflicts_with, retry_typed_transaction, retry_typed_write, retry_write,
    transact_with_retry,
};

use std::collections::HashMap;
use std::fmt;

use aws_sdk_dynamodb::types::AttributeValue;

/// One DynamoDB item as the SDK returns it.
pub type Item = HashMap<String, AttributeValue>;

/// A number attribute that is present but is not a number of the wanted
/// type: stored as another type, or a value that does not parse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidNumber {
    pub attribute: String,
}

impl fmt::Display for InvalidNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid number attribute {}", self.attribute)
    }
}

impl std::error::Error for InvalidNumber {}

/// A boolean attribute that is present but is not a boolean.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidBool {
    pub attribute: String,
}

impl fmt::Display for InvalidBool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid boolean attribute {}", self.attribute)
    }
}

impl std::error::Error for InvalidBool {}

#[cfg(test)]
mod tests {
    use super::InvalidNumber;

    #[test]
    fn an_invalid_number_names_the_attribute() {
        let invalid = InvalidNumber {
            attribute: "name".into(),
        };
        assert_eq!(invalid.to_string(), "invalid number attribute name");
    }
}
