//! Tabulary codec for DynamoDB numbers whose stored spelling is part of the contract.

use std::str::FromStr;

use aws_sdk_dynamodb::types::AttributeValue;
use tabulary::{
    Converter, DecodeContext, DecodeError, DecodeFault, EncodeContext, EncodeError, PathSegment,
    field::decode_optional, wire,
};

/// Parse the original DynamoDB number text using the target Rust type.
/// Tabulary's native integer codecs also accept decimal and exponent forms.
struct Codec;

impl<T: FromStr + ToString> Converter<T> for Codec {
    type Wire = wire::Number;

    fn encode(value: &T, _: &mut EncodeContext) -> Result<AttributeValue, EncodeError> {
        Ok(AttributeValue::N(value.to_string()))
    }

    fn decode(value: &AttributeValue, cx: &mut DecodeContext) -> Result<T, DecodeError> {
        let AttributeValue::N(text) = value else {
            return Err(cx.error(DecodeFault::InvalidNumber));
        };
        text.parse()
            .map_err(|_| cx.error(DecodeFault::InvalidNumber))
    }
}

/// Decode one field, preserving absence and naming a malformed attribute.
pub fn read<T: FromStr + ToString>(
    row: &crate::Item,
    record: &'static str,
    name: &str,
) -> Result<Option<T>, DecodeError> {
    let mut cx = DecodeContext::new(record).at(PathSegment::Attribute(name.to_owned()));
    decode_optional::<T, Codec>(row.get(name), &mut cx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Item;

    #[test]
    fn a_whole_number_decodes_from_its_stored_spelling() {
        let row = Item::from([("count".into(), AttributeValue::N("42".into()))]);
        assert_eq!(read::<u64>(&row, "Counter", "count"), Ok(Some(42)));
    }

    #[test]
    fn an_absent_field_reads_as_none() {
        assert_eq!(read::<i64>(&Item::new(), "Counter", "count"), Ok(None));
    }

    #[test]
    fn a_present_null_is_a_malformed_number() {
        let row = Item::from([("count".into(), AttributeValue::Null(true))]);
        let fault = read::<i64>(&row, "Counter", "count").unwrap_err();
        assert_eq!(fault.attribute(), Some("count"));
        assert_eq!(fault.kind, DecodeFault::InvalidNumber);
    }

    #[test]
    fn a_numeric_string_is_a_malformed_number() {
        let row = Item::from([("count".into(), AttributeValue::S("42".into()))]);
        let fault = read::<i64>(&row, "Counter", "count").unwrap_err();
        assert_eq!(fault.kind, DecodeFault::InvalidNumber);
    }

    #[test]
    fn decimal_spelling_cannot_supply_an_integer() {
        let row = Item::from([("count".into(), AttributeValue::N("42.0".into()))]);
        let fault = read::<i64>(&row, "Counter", "count").unwrap_err();
        assert_eq!(fault.kind, DecodeFault::InvalidNumber);
    }

    #[test]
    fn a_fractional_time_keeps_its_fraction() {
        let row = Item::from([("at".into(), AttributeValue::N("42.5".into()))]);
        assert_eq!(read::<f64>(&row, "Clock", "at"), Ok(Some(42.5)));
    }
}
