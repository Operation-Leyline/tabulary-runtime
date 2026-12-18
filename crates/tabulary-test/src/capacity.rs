//! Read and write units returned by an actual DynamoDB-compatible server.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use aws_sdk_dynamodb::config::interceptors::{
    AfterDeserializationInterceptorContextRef, BeforeSerializationInterceptorContextMut,
};
use aws_sdk_dynamodb::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_dynamodb::error::BoxError;
use aws_sdk_dynamodb::operation::{
    batch_get_item::{BatchGetItemInput, BatchGetItemOutput},
    get_item::{GetItemInput, GetItemOutput},
    put_item::{PutItemInput, PutItemOutput},
    query::{QueryInput, QueryOutput},
    update_item::{UpdateItemInput, UpdateItemOutput},
};
use aws_sdk_dynamodb::types::{ConsumedCapacity, ReturnConsumedCapacity};

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Capacity {
    pub read: f64,
    pub write: f64,
    pub reads: usize,
    pub writes: usize,
}

/// Asks for capacity on the test client's item operations. Responses without
/// telemetry (including failed conditions) do not add units to these totals.
#[derive(Clone, Debug, Default)]
pub struct CapacityRecorder(Arc<Mutex<BTreeMap<String, Capacity>>>);

impl CapacityRecorder {
    pub fn take(&self, table: &str) -> Capacity {
        self.0.lock().unwrap().remove(table).unwrap_or_default()
    }

    fn add(&self, report: Option<&ConsumedCapacity>, read: bool) {
        let report = report.expect("the emulator should report consumed capacity");
        let table = report.table_name().expect("capacity names the table");
        let units = report
            .capacity_units()
            .expect("TOTAL includes capacity units");
        let mut totals = self.0.lock().unwrap();
        let total = totals.entry(table.to_owned()).or_default();
        if read {
            total.read += units;
            total.reads += 1;
        } else {
            total.write += units;
            total.writes += 1;
        }
    }
}

impl Intercept for CapacityRecorder {
    fn name(&self) -> &'static str {
        "dynoxide-capacity"
    }

    fn modify_before_serialization(
        &self,
        context: &mut BeforeSerializationInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let input = context.input_mut();
        let total = Some(ReturnConsumedCapacity::Total);
        if let Some(request) = input.downcast_mut::<QueryInput>() {
            request.return_consumed_capacity = total;
        } else if let Some(request) = input.downcast_mut::<GetItemInput>() {
            request.return_consumed_capacity = total;
        } else if let Some(request) = input.downcast_mut::<BatchGetItemInput>() {
            request.return_consumed_capacity = total;
        } else if let Some(request) = input.downcast_mut::<PutItemInput>() {
            request.return_consumed_capacity = total;
        } else if let Some(request) = input.downcast_mut::<UpdateItemInput>() {
            request.return_consumed_capacity = total;
        }
        Ok(())
    }

    fn read_after_deserialization(
        &self,
        context: &AfterDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let Ok(output) = context.output_or_error() else {
            return Ok(());
        };
        if let Some(out) = output.downcast_ref::<QueryOutput>() {
            self.add(out.consumed_capacity(), true);
        } else if let Some(out) = output.downcast_ref::<GetItemOutput>() {
            self.add(out.consumed_capacity(), true);
        } else if let Some(out) = output.downcast_ref::<BatchGetItemOutput>() {
            for report in out.consumed_capacity() {
                self.add(Some(report), true);
            }
        } else if let Some(out) = output.downcast_ref::<PutItemOutput>() {
            self.add(out.consumed_capacity(), false);
        } else if let Some(out) = output.downcast_ref::<UpdateItemOutput>() {
            self.add(out.consumed_capacity(), false);
        }
        Ok(())
    }
}
