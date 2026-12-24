//! Runs a [`Program`] on a stored item. The partition of the bridge calls it through [`evaluate`].

use extenddb_core::types::Item;
use extenddb_core::{expression, validation};
use fokosdb_extenddb_wire::{Program, envelope};

#[derive(Debug, PartialEq)]
pub enum Outcome {
    /// The condition holds, and the program has no update.
    Holds,
    ConditionFailed,
    /// The envelope of the updated item.
    Write(String),
    /// The update of an absent item only removes attributes, so there is nothing to write.
    Nothing,
    /// The message of a `ValidationException`.
    Invalid(String),
}

/// Runs the envelope of a program on the envelope of the stored item.
///
/// # Errors
///
/// The program or the stored item does not parse.
pub fn run(stored: Option<&str>, program: &str) -> Result<Outcome, String> {
    let program: Program = envelope::decode(program)?;
    let stored: Option<Item> = stored.map(envelope::decode).transpose()?;
    let mut maps = expression::ExpressionMaps::new(program.names, program.values);
    maps.finished_item_sizing = program.finished_item_sizing;

    if let Some(condition) = program.condition {
        let absent = Item::new();
        let item = stored.as_ref().unwrap_or(&absent);
        match expression::evaluate_condition(&condition.into(), item, &maps) {
            Ok(true) => {}
            Ok(false) => return Ok(Outcome::ConditionFailed),
            Err(e) => return Ok(Outcome::Invalid(e.to_string())),
        }
    }
    let Some(update) = program.update else {
        return Ok(Outcome::Holds);
    };

    let actions: Vec<_> = update.actions.into_iter().map(Into::into).collect();
    let absent = stored.is_none();
    let mut item = stored.unwrap_or(update.key);
    if let Err(e) = expression::apply_update_validated(
        &actions,
        &mut item,
        &maps,
        &[],
        &update.attribute_definitions,
    )
    .and_then(|_| {
        validation::validate_update_item_size(&item, &actions, &maps, update.max_item_size_bytes)
    }) {
        return Ok(Outcome::Invalid(e.to_string()));
    }
    if absent && expression::removes_only(&actions) {
        return Ok(Outcome::Nothing);
    }
    Ok(Outcome::Write(envelope::encode(&item)?))
}

/// Allocates `len` bytes for an argument of [`evaluate`].
#[unsafe(no_mangle)]
pub extern "C" fn allocate(len: usize) -> *mut u8 {
    Box::into_raw(vec![0u8; len].into_boxed_slice()).cast()
}

/// Frees the bytes of [`allocate`] or of the result of [`evaluate`].
///
/// # Safety
///
/// `pointer` and `len` must be of one such allocation, and each allocation is freed one time.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn release(pointer: *mut u8, len: usize) {
    drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(pointer, len)) });
}

/// Calls [`run`] with two UTF-8 texts. A null `stored` means that no item exists.
///
/// The result is `pointer << 32 | len` of one tag byte and a UTF-8 text. The tag is `H` holds,
/// `C` condition failed, `W` write, `N` nothing to write, `V` validation error, or `E` a bad argument.
///
/// # Safety
///
/// Each pointer and length must be of an initialized allocation of [`allocate`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn evaluate(
    stored: *const u8,
    stored_len: usize,
    program: *const u8,
    program_len: usize,
) -> u64 {
    let text = |pointer: *const u8, len: usize| {
        std::str::from_utf8(unsafe { std::slice::from_raw_parts(pointer, len) })
            .map_err(|e| e.to_string())
    };
    let result = (|| {
        let stored = (!stored.is_null())
            .then(|| text(stored, stored_len))
            .transpose()?;
        run(stored, text(program, program_len)?)
    })();
    let (tag, body) = match result {
        Ok(Outcome::Holds) => (b'H', String::new()),
        Ok(Outcome::ConditionFailed) => (b'C', String::new()),
        Ok(Outcome::Write(envelope)) => (b'W', envelope),
        Ok(Outcome::Nothing) => (b'N', String::new()),
        Ok(Outcome::Invalid(message)) => (b'V', message),
        Err(message) => (b'E', message),
    };
    let mut output = Vec::with_capacity(body.len() + 1);
    output.push(tag);
    output.extend_from_slice(body.as_bytes());
    let output = output.into_boxed_slice();
    let len = output.len() as u64;
    ((Box::into_raw(output).cast::<u8>() as u64) << 32) | len
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::expression::{ExpressionMaps, parse_condition, parse_update, tokenize};
    use fokosdb_extenddb_wire::Update;

    fn item(json: &str) -> Item {
        serde_json::from_str(json).unwrap()
    }

    fn program(condition: Option<&str>, update: Option<&str>, values: &str) -> String {
        let maps = ExpressionMaps::new(Default::default(), serde_json::from_str(values).unwrap());
        let condition = condition.map(|c| parse_condition(&tokenize(c).unwrap()).unwrap());
        let update = update.map(|u| Update {
            key: item(r#"{"pk":{"S":"a"}}"#),
            actions: parse_update(&tokenize(u).unwrap())
                .unwrap()
                .iter()
                .map(Into::into)
                .collect(),
            attribute_definitions: vec![],
            max_item_size_bytes: 400 * 1024,
        });
        envelope::encode(&Program::new(condition.as_ref(), update, &maps)).unwrap()
    }

    fn written(outcome: Outcome) -> Item {
        match outcome {
            Outcome::Write(text) => envelope::decode(&text).unwrap(),
            other => panic!("{other:?}"),
        }
    }

    const STORED: &str = r#"{"i":{"pk":{"S":"a"},"n":{"N":"1"}}}"#;
    const ONE: &str = r#"{"x":{"N":"1"}}"#;

    #[test]
    fn a_condition_alone_reports_its_result() {
        let holds = program(Some("n = :x"), None, ONE);
        assert_eq!(run(Some(STORED), &holds).unwrap(), Outcome::Holds);
        assert_eq!(run(None, &holds).unwrap(), Outcome::ConditionFailed);
        let absent = program(Some("attribute_not_exists(pk)"), None, "{}");
        assert_eq!(run(None, &absent).unwrap(), Outcome::Holds);
    }

    #[test]
    fn an_update_starts_from_the_stored_item_or_from_the_key() {
        let add = program(None, Some("ADD n :x"), ONE);
        assert_eq!(
            written(run(Some(STORED), &add).unwrap()),
            item(r#"{"pk":{"S":"a"},"n":{"N":"2"}}"#)
        );
        assert_eq!(
            written(run(None, &add).unwrap()),
            item(r#"{"pk":{"S":"a"},"n":{"N":"1"}}"#)
        );
    }

    #[test]
    fn an_update_that_only_removes_does_not_create_an_item() {
        let remove = program(None, Some("REMOVE n"), "{}");
        assert_eq!(run(None, &remove).unwrap(), Outcome::Nothing);
        assert_eq!(
            written(run(Some(STORED), &remove).unwrap()),
            item(r#"{"pk":{"S":"a"}}"#)
        );
    }

    #[test]
    fn a_wrong_type_and_a_large_item_are_validation_errors() {
        let add = program(None, Some("ADD n :x"), r#"{"x":{"S":"a"}}"#);
        assert!(matches!(
            run(Some(STORED), &add).unwrap(),
            Outcome::Invalid(_)
        ));
        let large = format!(r#"{{"x":{{"S":"{}"}}}}"#, "a".repeat(400 * 1024));
        let set = program(None, Some("SET s = :x"), &large);
        assert!(matches!(
            run(Some(STORED), &set).unwrap(),
            Outcome::Invalid(_)
        ));
    }

    #[test]
    fn a_bad_argument_is_an_error() {
        assert!(run(None, "{}").is_err());
        assert!(run(Some("no"), &program(None, None, "{}")).is_err());
    }
}
