//! The envelope: the JSON text that FokosDB stores for one DynamoDB item.
//!
//! `{"i": <DynamoDB JSON>}`, or `{"z": "<base64 of the deflated DynamoDB JSON>"}` for a large item.
//! DynamoDB JSON can be many times larger than the size that DynamoDB counts for an item, and FokosDB
//! refuses an item above 1 MiB. A program uses the same format.

use std::borrow::Cow;
use std::io::{Read, Write};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// A JSON text above this size is compressed.
const MAX_PLAIN_BYTES: usize = 512 * 1024;

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    i: Option<&'a RawValue>,
    #[serde(borrow)]
    z: Option<Cow<'a, str>>,
}

/// The envelope of `value`.
///
/// # Errors
///
/// `value` does not serialize.
pub fn encode<T: Serialize>(value: &T) -> Result<String, String> {
    let json = serde_json::to_string(value).map_err(|e| e.to_string())?;
    if json.len() <= MAX_PLAIN_BYTES {
        return Ok(format!("{{\"i\":{json}}}"));
    }
    let mut encoder =
        flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(json.as_bytes())
        .map_err(|e| e.to_string())?;
    let deflated = encoder.finish().map_err(|e| e.to_string())?;
    Ok(format!("{{\"z\":\"{}\"}}", STANDARD.encode(deflated)))
}

/// The value of an envelope.
///
/// # Errors
///
/// The text is not an envelope of a `T`.
pub fn decode<T: for<'a> Deserialize<'a>>(envelope: &str) -> Result<T, String> {
    let Envelope { i, z } = serde_json::from_str(envelope).map_err(|e| e.to_string())?;
    match (i, z) {
        (Some(json), None) => crate::from_json(json.get()),
        (None, Some(text)) => {
            let deflated = STANDARD.decode(&*text).map_err(|e| e.to_string())?;
            let mut json = String::new();
            flate2::read::DeflateDecoder::new(&deflated[..])
                .read_to_string(&mut json)
                .map_err(|e| e.to_string())?;
            crate::from_json(&json)
        }
        _ => return Err("the envelope must have one of `i` and `z`".to_owned()),
    }
    .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::{AttributeValue, Item, item_size_bytes};

    /// The limit of FokosDB for the data of one item, less a margin for the keys and the row.
    const FOKOSDB_MAX: usize = 1024 * 1024 - 8 * 1024;

    fn item(value: AttributeValue) -> Item {
        Item::from([("v".to_owned(), value)])
    }

    /// A small deterministic generator, so that a failure repeats.
    fn random(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    #[test]
    fn a_small_item_is_plain_and_a_large_one_is_compressed() {
        let small = item(AttributeValue::S("a\u{0}\"".to_owned()));
        assert_eq!(encode(&small).unwrap(), r#"{"i":{"v":{"S":"a\u0000\""}}}"#);
        assert_eq!(decode::<Item>(&encode(&small).unwrap()).unwrap(), small);
        let large = item(AttributeValue::S("a".repeat(MAX_PLAIN_BYTES)));
        assert!(encode(&large).unwrap().starts_with("{\"z\":"));
        assert_eq!(decode::<Item>(&encode(&large).unwrap()).unwrap(), large);
    }

    #[test]
    fn an_unknown_member_is_ignored_and_a_missing_item_is_refused() {
        assert_eq!(
            decode::<Item>(r#"{"g0":{"h":"61"},"i":{"v":{"N":"1"}}}"#).unwrap(),
            item(AttributeValue::N("1".to_owned()))
        );
        assert!(decode::<Item>("{}").is_err());
    }

    /// Fills an item with one shape of value up to the item limit of DynamoDB, and checks that the
    /// envelope fits in FokosDB and that nothing is lost.
    #[test]
    fn each_shape_of_a_full_item_fits() {
        const LIMIT: usize = 400 * 1024;
        type Shape = fn(&mut u64) -> AttributeValue;
        let shapes: [(&str, Shape); 9] = [
            ("null", |_| AttributeValue::Null),
            ("digit", |s| AttributeValue::N((random(s) % 10).to_string())),
            ("five digits", |s| {
                AttributeValue::N((10_000 + random(s) % 90_000).to_string())
            }),
            ("38 digits", |s| {
                AttributeValue::N(format!(
                    "1{:018}{:019}",
                    random(s) % 10u64.pow(18),
                    random(s) % 10u64.pow(19)
                ))
            }),
            ("small fraction", |s| {
                AttributeValue::N(format!("0.{}{}", "0".repeat(120), 1 + random(s) % 9))
            }),
            ("empty text", |_| AttributeValue::S(String::new())),
            ("one character", |s| {
                AttributeValue::S(char::from(32 + (random(s) % 95) as u8).to_string())
            }),
            ("control characters", |s| {
                AttributeValue::S(
                    (0..64)
                        .map(|_| char::from((random(s) % 32) as u8))
                        .collect(),
                )
            }),
            ("bytes", |s| {
                AttributeValue::B((0..64).map(|_| random(s) as u8).collect())
            }),
        ];
        for (name, shape) in shapes {
            let mut seed = 0x9e37_79b9_7f4a_7c15;
            let mut list = |length: usize| {
                item(AttributeValue::L(
                    (0..length).map(|_| shape(&mut seed)).collect(),
                ))
            };
            // The size of a sample gives the length of a list that is almost at the limit.
            let length = LIMIT * 1000 / item_size_bytes(&list(1000));
            let full = list(length * 99 / 100);
            let size = item_size_bytes(&full);
            assert!((LIMIT * 9 / 10..=LIMIT).contains(&size), "{name}: {size}");
            let envelope = encode(&full).unwrap();
            assert!(
                envelope.len() <= FOKOSDB_MAX,
                "{name}: {} bytes",
                envelope.len()
            );
            assert_eq!(decode::<Item>(&envelope).unwrap(), full, "{name}");
        }
    }
}
