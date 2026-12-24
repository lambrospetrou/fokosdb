//! The sort key range of a Query.

use extenddb_core::expression::{CompareOp, Expr, ExpressionMaps, KeyCondition, SortKeyCondition};
use extenddb_core::types::{AttributeValue, Item, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::sk_info;
use serde::Serialize;

use crate::keys::{attribute, base64, hash_key_bytes, sort_key_bytes};

/// The items of one hash key that a Query reads.
#[derive(Debug, Serialize)]
pub struct Selection {
    #[serde(rename = "hashKey")]
    hash_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    lower: Option<Bound>,
    #[serde(skip_serializing_if = "Option::is_none")]
    upper: Option<Bound>,
}

#[derive(Debug, Serialize)]
struct Bound {
    value: String,
    inclusive: bool,
}

type Bytes = (Vec<u8>, bool);

impl Selection {
    /// The start key becomes a bound, because the hash key is the same.
    pub fn new(
        table: &TableKeyInfo,
        condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        start: Option<&Item>,
    ) -> Result<Self, StorageError> {
        let hash_key = base64(&hash_key_bytes(value(&condition.pk_value, maps)?)?);
        let Some((name, kind)) = sk_info(&table.base_key_schema, &table.attribute_definitions)
        else {
            return Ok(Self {
                hash_key,
                lower: None,
                upper: None,
            });
        };
        let (mut lower, mut upper) = match &condition.sk_condition {
            Some(condition) => range(condition, |operand| {
                sort_key_bytes(value(operand, maps)?, kind)
            })?,
            None => (None, None),
        };
        if let Some(start) = start {
            let start = sort_key_bytes(attribute(start, name)?, kind)?;
            if forward {
                if lower.as_ref().is_none_or(|(bytes, _)| *bytes <= start) {
                    lower = Some((start, false));
                }
            } else if upper.as_ref().is_none_or(|(bytes, _)| *bytes >= start) {
                upper = Some((start, false));
            }
        }
        let bound = |bytes: Option<Bytes>| {
            bytes.map(|(value, inclusive)| Bound {
                value: base64(&value),
                inclusive,
            })
        };
        Ok(Self {
            hash_key,
            lower: bound(lower),
            upper: bound(upper),
        })
    }
}

fn value<'a>(operand: &Expr, maps: &'a ExpressionMaps) -> Result<&'a AttributeValue, StorageError> {
    match operand {
        Expr::Placeholder(name) => maps
            .resolve_value(name)
            .map_err(|e| StorageError::Validation(e.to_string())),
        _ => Err(StorageError::Internal(
            "an operand of a key condition must be a value".to_owned(),
        )),
    }
}

fn range(
    condition: &SortKeyCondition,
    bytes: impl Fn(&Expr) -> Result<Vec<u8>, StorageError>,
) -> Result<(Option<Bytes>, Option<Bytes>), StorageError> {
    Ok(match condition {
        SortKeyCondition::Compare { op, value, .. } => {
            let value = bytes(value)?;
            match op {
                CompareOp::Eq => (Some((value.clone(), true)), Some((value, true))),
                CompareOp::Lt => (None, Some((value, false))),
                CompareOp::Le => (None, Some((value, true))),
                CompareOp::Gt => (Some((value, false)), None),
                CompareOp::Ge => (Some((value, true)), None),
                CompareOp::Ne => {
                    return Err(StorageError::Internal(
                        "a key condition cannot have <>".to_owned(),
                    ));
                }
            }
        }
        SortKeyCondition::Between { low, high, .. } => {
            (Some((bytes(low)?, true)), Some((bytes(high)?, true)))
        }
        SortKeyCondition::BeginsWith { prefix, .. } => {
            let prefix = bytes(prefix)?;
            let end = after_prefix(prefix.clone());
            (Some((prefix, true)), end.map(|end| (end, false)))
        }
    })
}

/// The first byte string after each string that starts with `prefix`. None when there is none.
fn after_prefix(mut prefix: Vec<u8>) -> Option<Vec<u8>> {
    while let Some(last) = prefix.pop() {
        if last < u8::MAX {
            prefix.push(last + 1);
            return Some(prefix);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_end_of_a_prefix_skips_each_last_byte_255() {
        assert_eq!(after_prefix(b"ab".to_vec()), Some(b"ac".to_vec()));
        assert_eq!(after_prefix(vec![1, 255, 255]), Some(vec![2]));
        assert_eq!(after_prefix(vec![255]), None);
        assert_eq!(after_prefix(vec![]), None);
    }
}
