//! Single-write claim and settlement for Crucible's idempotency interceptor.
//!
//! Crucible owns caller binding, step tracking, and the meaning of a stored
//! response. The store owns atomicity and keeps the supplied response opaque.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_dynamodb::operation::put_item::PutItemError;
use aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder;
use aws_sdk_dynamodb::types::{AttributeValue, ReturnValuesOnConditionCheckFailure};
use crucible_server_runtime_rust::idempotency::{
    Claim, Fingerprint, IdempotencyKey, IdempotencyStore, Ownership, StoredResponse,
};
use thiserror::Error;

use crate::{ConditionalWrite, Item, ignore_conditional};

/// String partition key for a table with no sort key.
pub const PARTITION_KEY: &str = "idempotencyKey";
/// DynamoDB TTL attribute, in whole epoch seconds.
pub const TTL_ATTRIBUTE: &str = "expiresAt";

const DEADLINE: &str = "deadlineNanos";
const FINGERPRINT: &str = "fingerprint";
const ATTEMPT: &str = "attempt";
const RESPONSE: &str = "response";

// Older stores wrote only the whole-second TTL. Keep their receipts until that expiry.
const CLAIMABLE: &str = "attribute_not_exists(#key) OR #deadline <= :now     OR (attribute_not_exists(#deadline) AND #ttl <= :seconds)";
const HELD: &str = "#attempt = :attempt AND attribute_not_exists(#response)";

/// DynamoDB-backed Crucible claims. Supply a client and a table with string
/// partition key [`PARTITION_KEY`] and TTL enabled on [`TTL_ATTRIBUTE`].
///
/// Use Crucible's authenticated caller binding to supply principal and tenant
/// identity. Only its digest becomes the key. Stored responses can contain
/// sensitive output. Restrict access to the table and use the service's
/// encryption and retention policy.
#[derive(Clone)]
pub struct DynamoIdempotencyStore {
    client: Client,
    table: String,
}

impl DynamoIdempotencyStore {
    pub fn new(client: Client, table: impl Into<String>) -> Self {
        Self {
            client,
            table: table.into(),
        }
    }

    fn update(
        &self,
        key: &IdempotencyKey,
        attempt: &str,
        expires: SystemTime,
    ) -> Result<UpdateItemFluentBuilder, StoreError> {
        let expires = since_epoch(expires)?;
        Ok(self
            .client
            .update_item()
            .table_name(&self.table)
            .key(PARTITION_KEY, digest(key))
            .condition_expression(HELD)
            .expression_attribute_names("#attempt", ATTEMPT)
            .expression_attribute_names("#response", RESPONSE)
            .expression_attribute_names("#deadline", DEADLINE)
            .expression_attribute_names("#ttl", TTL_ATTRIBUTE)
            .expression_attribute_values(":attempt", text(attempt))
            .expression_attribute_values(":deadline", number(expires.as_nanos()))
            .expression_attribute_values(":ttl", ttl(expires)))
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl IdempotencyStore for DynamoIdempotencyStore {
    async fn claim(
        &self,
        key: &IdempotencyKey,
        fingerprint: &Fingerprint,
        attempt: &str,
        now: SystemTime,
        expires: SystemTime,
    ) -> crucible_server_runtime_rust::Result<Claim> {
        let now = since_epoch(now)?;
        let expires = since_epoch(expires)?;
        let result = self
            .client
            .put_item()
            .table_name(&self.table)
            .item(PARTITION_KEY, digest(key))
            .item(FINGERPRINT, AttributeValue::S(fingerprint.to_hex()))
            .item(ATTEMPT, text(attempt))
            .item(DEADLINE, number(expires.as_nanos()))
            .item(TTL_ATTRIBUTE, ttl(expires))
            .condition_expression(CLAIMABLE)
            .expression_attribute_names("#key", PARTITION_KEY)
            .expression_attribute_names("#deadline", DEADLINE)
            .expression_attribute_names("#ttl", TTL_ATTRIBUTE)
            .expression_attribute_values(":now", number(now.as_nanos()))
            .expression_attribute_values(":seconds", number(now.as_secs()))
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
            .send()
            .await;
        match result {
            Ok(_) => Ok(Claim::Fresh),
            Err(error) => match error.as_service_error() {
                Some(PutItemError::ConditionalCheckFailedException(refusal)) => {
                    existing_claim(refusal.item()).map_err(Into::into)
                }
                _ => Err(request_error("PutItem", &error).into()),
            },
        }
    }

    async fn hold(
        &self,
        key: &IdempotencyKey,
        attempt: &str,
        expires: SystemTime,
    ) -> crucible_server_runtime_rust::Result<Ownership> {
        let result = self
            .update(key, attempt, expires)?
            .update_expression("SET #deadline = :deadline, #ttl = :ttl")
            .send()
            .await;
        ownership(result, "UpdateItem")
    }

    async fn complete(
        &self,
        key: &IdempotencyKey,
        attempt: &str,
        response: &StoredResponse,
        expires: SystemTime,
    ) -> crucible_server_runtime_rust::Result<Ownership> {
        let result = self
            .update(key, attempt, expires)?
            .update_expression("SET #deadline = :deadline, #ttl = :ttl, #response = :response")
            .expression_attribute_values(":response", text(response.as_str()))
            .send()
            .await;
        ownership(result, "UpdateItem")
    }

    async fn release(
        &self,
        key: &IdempotencyKey,
        attempt: &str,
    ) -> crucible_server_runtime_rust::Result<Ownership> {
        let result = self
            .client
            .delete_item()
            .table_name(&self.table)
            .key(PARTITION_KEY, digest(key))
            .condition_expression(HELD)
            .expression_attribute_names("#attempt", ATTEMPT)
            .expression_attribute_names("#response", RESPONSE)
            .expression_attribute_values(":attempt", text(attempt))
            .send()
            .await;
        ownership(result, "DeleteItem")
    }
}

fn existing_claim(item: Option<&Item>) -> Result<Claim, StoreError> {
    let item = item.ok_or(StoreError::MissingClaim)?;
    let fingerprint = item
        .get(FINGERPRINT)
        .and_then(|value| value.as_s().ok())
        .and_then(|value| Fingerprint::from_hex(value))
        .ok_or(StoreError::InvalidFingerprint)?;
    match item.get(RESPONSE) {
        None => Ok(Claim::InFlight { fingerprint }),
        Some(value) => {
            let stored = value.as_s().map_err(|_| StoreError::InvalidResponse)?;
            Ok(Claim::Replay {
                fingerprint,
                response: StoredResponse::new(stored),
            })
        }
    }
}

fn ownership<T, E: ConditionalWrite + ProvideErrorMetadata>(
    result: Result<T, SdkError<E>>,
    operation: &'static str,
) -> crucible_server_runtime_rust::Result<Ownership> {
    match ignore_conditional(result) {
        Ok(Some(_)) => Ok(Ownership::Held),
        Ok(None) => Ok(Ownership::Lost),
        Err(error) => Err(request_error(operation, &error).into()),
    }
}

#[derive(Debug, Error)]
enum StoreError {
    #[error("a refused idempotency claim did not include the winning item")]
    MissingClaim,
    #[error("the idempotency item has an invalid fingerprint")]
    InvalidFingerprint,
    #[error("the idempotency item has a non-string response")]
    InvalidResponse,
    #[error("idempotency time precedes the Unix epoch")]
    BeforeEpoch(#[from] std::time::SystemTimeError),
    #[error("idempotency {operation} failed ({kind})")]
    Request {
        operation: &'static str,
        kind: String,
    },
}

fn request_error<E: ProvideErrorMetadata>(
    operation: &'static str,
    error: &SdkError<E>,
) -> StoreError {
    let kind = match error {
        SdkError::ServiceError(service) => service.err().code().unwrap_or("service error"),
        SdkError::ConstructionFailure(_) => "construction failure",
        SdkError::TimeoutError(_) => "timeout",
        SdkError::DispatchFailure(_) => "dispatch failure",
        SdkError::ResponseError(_) => "response error",
        _ => "SDK failure",
    };
    // Error messages and bodies can quote the stored response, including sensitive fields.
    StoreError::Request {
        operation,
        kind: kind.to_owned(),
    }
}

fn since_epoch(time: SystemTime) -> Result<Duration, StoreError> {
    Ok(time.duration_since(UNIX_EPOCH)?)
}

fn ttl(expires: Duration) -> AttributeValue {
    // Round up so asynchronous TTL deletion cannot precede the exact deadline.
    number(u128::from(expires.as_secs()) + u128::from(expires.subsec_nanos() != 0))
}

fn digest(key: &IdempotencyKey) -> AttributeValue {
    AttributeValue::S(key.digest())
}

fn text(value: &str) -> AttributeValue {
    AttributeValue::S(value.to_owned())
}

fn number(value: impl ToString) -> AttributeValue {
    AttributeValue::N(value.to_string())
}
