//! A copy of the expression trees of ExtendDB that can be serialized. A new kind of node in ExtendDB
//! is a compile error here.

use extenddb_core::expression as core;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PathElement {
    Attribute(String),
    Index(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum ArithOp {
    Add,
    Sub,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Expr {
    Path(Vec<PathElement>),
    Placeholder(String),
    Compare(Box<Expr>, CompareOp, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Function(String, Vec<Expr>),
    Arithmetic(Box<Expr>, ArithOp, Box<Expr>),
    Between(Box<Expr>, Box<Expr>, Box<Expr>),
    In(Box<Expr>, Vec<Expr>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Action {
    Set(Vec<PathElement>, Expr),
    Remove(Vec<PathElement>),
    Add(Vec<PathElement>, Expr),
    Delete(Vec<PathElement>, Expr),
}

/// Two enums with the same unit variants, converted both ways.
macro_rules! same_variants {
    ($name:ident: $($variant:ident),+) => {
        impl From<core::$name> for $name {
            fn from(op: core::$name) -> Self {
                match op { $(core::$name::$variant => Self::$variant),+ }
            }
        }
        impl From<$name> for core::$name {
            fn from(op: $name) -> Self {
                match op { $($name::$variant => Self::$variant),+ }
            }
        }
    };
}
same_variants!(CompareOp: Eq, Ne, Lt, Le, Gt, Ge);
same_variants!(ArithOp: Add, Sub);

fn path_to_wire(path: &[core::PathElement]) -> Vec<PathElement> {
    path.iter()
        .map(|element| match element {
            core::PathElement::Attribute(name) => PathElement::Attribute(name.clone()),
            core::PathElement::Index(index) => PathElement::Index(*index),
        })
        .collect()
}

fn path_from_wire(path: Vec<PathElement>) -> Vec<core::PathElement> {
    path.into_iter()
        .map(|element| match element {
            PathElement::Attribute(name) => core::PathElement::Attribute(name),
            PathElement::Index(index) => core::PathElement::Index(index),
        })
        .collect()
}

fn to_wire(expr: &core::Expr) -> Box<Expr> {
    Box::new(expr.into())
}

fn from_wire(expr: Expr) -> Box<core::Expr> {
    Box::new(expr.into())
}

impl From<&core::Expr> for Expr {
    fn from(expr: &core::Expr) -> Self {
        match expr {
            core::Expr::Path(path) => Self::Path(path_to_wire(path)),
            core::Expr::Placeholder(name) => Self::Placeholder(name.clone()),
            core::Expr::Compare { left, op, right } => {
                Self::Compare(to_wire(left), (*op).into(), to_wire(right))
            }
            core::Expr::And(left, right) => Self::And(to_wire(left), to_wire(right)),
            core::Expr::Or(left, right) => Self::Or(to_wire(left), to_wire(right)),
            core::Expr::Not(operand) => Self::Not(to_wire(operand)),
            core::Expr::Function { name, args } => {
                Self::Function(name.clone(), args.iter().map(Into::into).collect())
            }
            core::Expr::Arithmetic { left, op, right } => {
                Self::Arithmetic(to_wire(left), (*op).into(), to_wire(right))
            }
            core::Expr::Between { operand, low, high } => {
                Self::Between(to_wire(operand), to_wire(low), to_wire(high))
            }
            core::Expr::In { operand, list } => {
                Self::In(to_wire(operand), list.iter().map(Into::into).collect())
            }
        }
    }
}

impl From<Expr> for core::Expr {
    fn from(expr: Expr) -> Self {
        match expr {
            Expr::Path(path) => Self::Path(path_from_wire(path)),
            Expr::Placeholder(name) => Self::Placeholder(name),
            Expr::Compare(left, op, right) => Self::Compare {
                left: from_wire(*left),
                op: op.into(),
                right: from_wire(*right),
            },
            Expr::And(left, right) => Self::And(from_wire(*left), from_wire(*right)),
            Expr::Or(left, right) => Self::Or(from_wire(*left), from_wire(*right)),
            Expr::Not(operand) => Self::Not(from_wire(*operand)),
            Expr::Function(name, args) => Self::Function {
                name,
                args: args.into_iter().map(Into::into).collect(),
            },
            Expr::Arithmetic(left, op, right) => Self::Arithmetic {
                left: from_wire(*left),
                op: op.into(),
                right: from_wire(*right),
            },
            Expr::Between(operand, low, high) => Self::Between {
                operand: from_wire(*operand),
                low: from_wire(*low),
                high: from_wire(*high),
            },
            Expr::In(operand, list) => Self::In {
                operand: from_wire(*operand),
                list: list.into_iter().map(Into::into).collect(),
            },
        }
    }
}

impl From<&core::UpdateAction> for Action {
    fn from(action: &core::UpdateAction) -> Self {
        match action {
            core::UpdateAction::Set { path, value } => Self::Set(path_to_wire(path), value.into()),
            core::UpdateAction::Remove { path } => Self::Remove(path_to_wire(path)),
            core::UpdateAction::Add { path, value } => Self::Add(path_to_wire(path), value.into()),
            core::UpdateAction::Delete { path, value } => {
                Self::Delete(path_to_wire(path), value.into())
            }
        }
    }
}

impl From<Action> for core::UpdateAction {
    fn from(action: Action) -> Self {
        match action {
            Action::Set(path, value) => Self::Set {
                path: path_from_wire(path),
                value: value.into(),
            },
            Action::Remove(path) => Self::Remove {
                path: path_from_wire(path),
            },
            Action::Add(path, value) => Self::Add {
                path: path_from_wire(path),
                value: value.into(),
            },
            Action::Delete(path, value) => Self::Delete {
                path: path_from_wire(path),
                value: value.into(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::expression::{parse_condition, parse_update, tokenize};

    #[test]
    fn each_kind_of_node_survives_the_wire() {
        let condition = "(a.b[2] = :x OR NOT c <> :y) AND d < :x AND e <= :x AND f > :x AND g >= :x \
                         AND begins_with(h, :p) AND i BETWEEN :l AND :h AND j IN (:x, :y)";
        let tree = parse_condition(&tokenize(condition).unwrap()).unwrap();
        let json = serde_json::to_string(&Expr::from(&tree)).unwrap();
        assert_eq!(
            core::Expr::from(crate::from_json::<Expr>(&json).unwrap()),
            tree
        );

        let update =
            "SET a = b + :x, c = c - :y, d = if_not_exists(e, :z) REMOVE f[1] ADD g :n DELETE h :s";
        let actions = parse_update(&tokenize(update).unwrap()).unwrap();
        let wire: Vec<Action> = actions.iter().map(Into::into).collect();
        let json = serde_json::to_string(&wire).unwrap();
        let back: Vec<core::UpdateAction> = crate::from_json::<Vec<Action>>(&json)
            .unwrap()
            .into_iter()
            .map(Into::into)
            .collect();
        assert_eq!(back, actions);
    }

    #[test]
    fn a_tree_deeper_than_the_limit_of_serde_json_survives_the_wire() {
        let condition = vec!["a = :x"; 150].join(" AND ");
        let tree = parse_condition(&tokenize(&condition).unwrap()).unwrap();
        let json = serde_json::to_string(&Expr::from(&tree)).unwrap();
        assert_eq!(
            core::Expr::from(crate::from_json::<Expr>(&json).unwrap()),
            tree
        );
    }
}
