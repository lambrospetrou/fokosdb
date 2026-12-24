//! The formats that the provider and the evaluator share: the envelope of a stored item, and the
//! program that a write sends to the evaluator.

pub mod envelope;
pub mod expr;

use std::collections::HashMap;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeDefinition, AttributeValue, Item};
use serde::{Deserialize, Serialize};

/// What a write evaluates on the partition, next to the stored item.
#[derive(Debug, Serialize, Deserialize)]
pub struct Program {
    pub condition: Option<expr::Expr>,
    /// Absent for a put and for a delete.
    pub update: Option<Update>,
    pub names: HashMap<String, String>,
    pub values: HashMap<String, AttributeValue>,
    /// `ExpressionMaps::finished_item_sizing`.
    pub finished_item_sizing: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Update {
    /// The key of the item. An update of an absent item starts from it.
    pub key: Item,
    pub actions: Vec<expr::Action>,
    pub attribute_definitions: Vec<AttributeDefinition>,
    pub max_item_size_bytes: usize,
}

impl Program {
    #[must_use]
    pub fn new(
        condition: Option<&extenddb_core::expression::Expr>,
        update: Option<Update>,
        maps: &ExpressionMaps,
    ) -> Self {
        Self {
            condition: condition.map(Into::into),
            update,
            names: maps.names.clone(),
            values: maps.values.clone(),
            finished_item_sizing: maps.finished_item_sizing,
        }
    }
}

/// Parses JSON with no depth limit. The parser of ExtendDB bounds the depth of an expression, and it
/// permits more than the 128 levels of serde_json.
///
/// # Errors
///
/// The text is not JSON of the type `T`.
pub fn from_json<'a, T: Deserialize<'a>>(text: &'a str) -> serde_json::Result<T> {
    let mut deserializer = serde_json::Deserializer::from_str(text);
    deserializer.disable_recursion_limit();
    let value = T::deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(value)
}
