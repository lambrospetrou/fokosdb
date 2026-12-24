//! The bytes of the FokosDB keys. Their order is the order of DynamoDB.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bigdecimal::{BigDecimal, Zero};
use extenddb_core::types::{AttributeValue, Item, ScalarAttributeType, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{SortKeyValue, parse_sk, sk_info};
use serde::Serialize;

/// The key of an item, in base64.
#[derive(Debug, Serialize)]
pub struct Key {
    #[serde(rename = "hashKey")]
    hash_key: String,
    #[serde(rename = "sortKey", skip_serializing_if = "Option::is_none")]
    sort_key: Option<String>,
}

impl Key {
    /// The key of `item`, which can have more attributes.
    pub fn new(table: &TableKeyInfo, item: &Item) -> Result<Self, StorageError> {
        let hash_name = &table.base_key_schema[0].attribute_name;
        let sort_key = match sk_info(&table.base_key_schema, &table.attribute_definitions) {
            Some((name, kind)) => Some(base64(&sort_key_bytes(attribute(item, name)?, kind)?)),
            None => None,
        };
        Ok(Self {
            hash_key: base64(&hash_key_bytes(attribute(item, hash_name)?)?),
            sort_key,
        })
    }
}

pub fn base64(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

pub fn attribute<'a>(item: &'a Item, name: &str) -> Result<&'a AttributeValue, StorageError> {
    item.get(name)
        .ok_or_else(|| StorageError::Internal(format!("the key has no attribute {name}")))
}

pub fn hash_key_bytes(value: &AttributeValue) -> Result<Vec<u8>, StorageError> {
    let kind = match value {
        AttributeValue::S(_) => ScalarAttributeType::S,
        AttributeValue::B(_) => ScalarAttributeType::B,
        AttributeValue::N(_) => ScalarAttributeType::N,
        _ => {
            return Err(StorageError::Internal(
                "a hash key must be a string, a number, or binary".to_owned(),
            ));
        }
    };
    sort_key_bytes(value, kind)
}

pub fn sort_key_bytes(
    value: &AttributeValue,
    kind: ScalarAttributeType,
) -> Result<Vec<u8>, StorageError> {
    Ok(match parse_sk(value, kind)? {
        SortKeyValue::S(text) => text.into_bytes(),
        SortKeyValue::B(bytes) => bytes,
        SortKeyValue::N(number) => number_bytes(&number).into_bytes(),
    })
}

/// A text whose byte order is the order of the numbers. Equal numbers, such as `5` and `5.0`, give the
/// same text. It is the encoding of the SQLite backend of ExtendDB.
///
/// A number is `0.<digits> * 10^<exponent>`, with no zero at each end of the digits. The text has a
/// class (`0` negative, `1` zero, `2` positive), the exponent with a bias in 6 digits, and the digits.
/// A negative number has the complement of the exponent and of each digit. It ends with `:`, which
/// sorts after each digit, so that `-1.5` sorts before `-1`.
fn number_bytes(number: &BigDecimal) -> String {
    const BIAS: i64 = 100_000;
    if number.is_zero() {
        return "1".to_owned();
    }
    let (integer, scale) = number.abs().normalized().into_bigint_and_exponent();
    let digits = integer.to_string();
    let exponent = digits.len() as i64 - scale;
    if *number > BigDecimal::zero() {
        return format!("2{:06}{digits}", BIAS + exponent);
    }
    let complement: String = digits
        .bytes()
        .map(|digit| char::from(b'0' + b'9' - digit))
        .collect();
    format!("0{:06}{complement}:", BIAS - exponent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// Each number that DynamoDB can store: 38 digits, and an exponent from -130 to 125.
    fn number() -> impl Strategy<Value = BigDecimal> {
        (any::<bool>(), "[0-9]{1,38}", -130i64..=88).prop_map(|(negative, digits, exponent)| {
            let sign = if negative { "-" } else { "" };
            format!("{sign}{digits}e{exponent}").parse().unwrap()
        })
    }

    proptest! {
        #[test]
        fn the_byte_order_is_the_number_order(a in number(), b in number()) {
            prop_assert_eq!(number_bytes(&a).cmp(&number_bytes(&b)), a.cmp(&b));
        }

        #[test]
        fn close_numbers_keep_their_order(a in -2000i64..2000, b in -2000i64..2000, scale in -3i64..3) {
            let (a, b) = (BigDecimal::new(a.into(), scale), BigDecimal::new(b.into(), 1));
            prop_assert_eq!(number_bytes(&a).cmp(&number_bytes(&b)), a.cmp(&b));
        }
    }

    #[test]
    fn equal_numbers_give_one_key() {
        let key = |text: &str| hash_key_bytes(&AttributeValue::N(text.to_owned())).unwrap();
        for text in ["5.0", "5e0", "0.5e1", "+5"] {
            assert_eq!(key(text), key("5"));
        }
        assert_eq!(key("-0"), key("0"));
    }

    #[test]
    fn a_text_key_and_a_binary_key_are_their_bytes() {
        assert_eq!(
            hash_key_bytes(&AttributeValue::S("é".to_owned())).unwrap(),
            [0xc3, 0xa9]
        );
        assert_eq!(
            hash_key_bytes(&AttributeValue::B(vec![0, 255])).unwrap(),
            [0, 255]
        );
    }
}
