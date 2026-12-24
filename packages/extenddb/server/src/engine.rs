//! The storage engine: the catalog in SQLite, and the items in FokosDB.

use std::sync::Arc;

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, UpdateAction};
use extenddb_core::types::{
    CreateTableInput, DeleteTableInput, DescribeTableInput, Item, TableDescription, TableKeyInfo,
    UpdateTableInput, extract_key,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{
    DataEngine, IdempotencyKey, ItemPairResult, QueryResult, ReadOptions, StorageEngine,
    StreamCapture, TransactGetOp, TransactWriteImages, TransactWriteOp,
};
use fokosdb_extenddb_wire::{Program, Update, envelope};
use futures::future::{BoxFuture, FutureExt};
use serde::{Deserialize, Serialize};

use crate::bridge::Bridge;
use crate::cleanup::Deleted;
use crate::keys::Key;
use crate::query::Selection;

pub struct FokosEngine {
    pub sqlite: Arc<dyn StorageEngine>,
    pub bridge: Arc<Bridge>,
    /// The identity of the catalog. Two servers with different catalogs can use one bridge.
    pub catalog_id: String,
    max_item_size_bytes: usize,
}

/// The answer to a request for something that this backend does not support.
pub fn refuse<'a, T: Send + 'a>(what: &str) -> BoxFuture<'a, Result<T, StorageError>> {
    let error = StorageError::Unsupported(format!("The FokosDB backend does not support {what}"));
    async move { Err(error) }.boxed()
}

fn internal(error: impl std::fmt::Display) -> StorageError {
    StorageError::Internal(error.to_string())
}

#[derive(Serialize)]
struct Read<'a> {
    table: &'a str,
    #[serde(flatten)]
    key: Key,
}

#[derive(Deserialize)]
struct ReadAnswer {
    item: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Write<'a> {
    table: &'a str,
    #[serde(flatten)]
    key: Key,
    /// The new item of a put. A write with no item and no update deletes the item.
    #[serde(skip_serializing_if = "Option::is_none")]
    item: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    program: Option<String>,
    return_old: bool,
    return_new: bool,
}

#[derive(Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
enum WriteAnswer {
    Done {
        old: Option<String>,
        new: Option<String>,
    },
    ConditionFailed {
        old: Option<String>,
    },
    Invalid {
        message: String,
    },
}

#[derive(Serialize)]
struct Query<'a> {
    table: &'a str,
    #[serde(flatten)]
    selection: Selection,
    forward: bool,
    limit: Option<i64>,
}

#[derive(Serialize)]
struct Scan<'a> {
    table: &'a str,
    limit: Option<i64>,
    start: Option<Key>,
    segment: Option<Segment>,
}

#[derive(Serialize)]
struct Segment {
    index: i64,
    total: i64,
}

#[derive(Serialize)]
struct InSegment<'a> {
    table: &'a str,
    start: Key,
    segment: Segment,
}

#[derive(Deserialize)]
struct PageAnswer {
    items: Vec<String>,
    more: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InSegmentAnswer {
    in_segment: bool,
}

fn item(text: Option<String>) -> Result<Option<Item>, StorageError> {
    text.map(|text| envelope::decode(&text).map_err(internal))
        .transpose()
}

impl FokosEngine {
    pub async fn new(
        sqlite: Arc<dyn StorageEngine>,
        bridge: Arc<Bridge>,
        max_item_size_bytes: usize,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            catalog_id: sqlite.catalog_id().await?,
            sqlite,
            bridge,
            max_item_size_bytes,
        })
    }

    pub fn create_table(
        &self,
        account_id: &str,
        input: CreateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        if is_some_and_not_empty(&input.global_secondary_indexes) {
            return refuse("global secondary indexes");
        }
        if is_some_and_not_empty(&input.local_secondary_indexes) {
            return refuse("local secondary indexes");
        }
        if is_some_and_not_empty(&input.vector_indexes) {
            return refuse("vector indexes");
        }
        if input
            .stream_specification
            .as_ref()
            .is_some_and(|s| s.stream_enabled)
        {
            return refuse("streams");
        }
        self.sqlite.create_table(account_id, input)
    }

    pub fn update_table(
        &self,
        account_id: &str,
        input: UpdateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        if is_some_and_not_empty(&input.global_secondary_index_updates) {
            return refuse("global secondary indexes");
        }
        if is_some_and_not_empty(&input.vector_index_updates) {
            return refuse("vector indexes");
        }
        if input
            .stream_specification
            .as_ref()
            .is_some_and(|s| s.stream_enabled)
        {
            return refuse("streams");
        }
        self.sqlite.update_table(account_id, input)
    }

    /// Records the table for the cleanup, and then deletes it from the catalog. The cleanup deletes the
    /// items of a table only when the catalog does not have the table, so a stop between the two steps
    /// loses nothing.
    pub fn delete_table(
        &self,
        account_id: &str,
        input: DeleteTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        let account_id = account_id.to_owned();
        async move {
            let describe = DescribeTableInput {
                table_name: input.table_name.clone(),
            };
            let table = self.sqlite.describe_table(&account_id, describe).await?;
            let deleted = Deleted {
                table: table.table_id,
                account_id: account_id.clone(),
                table_name: table.table_name,
            };
            deleted.record(&self.bridge, &self.catalog_id).await?;
            self.sqlite.delete_table(&account_id, input).await
        }
        .boxed()
    }

    /// Sends a write, and gives the old and the new item when the request asks for them.
    fn write(
        &self,
        table: &TableKeyInfo,
        key: &Item,
        new: Option<Item>,
        program: Option<Program>,
        return_old: bool,
        return_new: bool,
    ) -> BoxFuture<'_, ItemPairResult> {
        let encoded = (|| {
            let item = new.as_ref().map(envelope::encode).transpose();
            let program = program.as_ref().map(envelope::encode).transpose();
            Ok((
                Key::new(table, key)?,
                item.map_err(internal)?,
                program.map_err(internal)?,
            ))
        })();
        let table = table.table_id.clone();
        async move {
            let (key, new, program) = encoded?;
            let request = Write {
                table: &table,
                key,
                item: new,
                program,
                return_old,
                return_new,
            };
            match self.bridge.call("write", &request).await? {
                WriteAnswer::Done { old, new } => Ok((item(old)?, item(new)?)),
                WriteAnswer::ConditionFailed { old } => {
                    Err(StorageError::ConditionFailed(item(old)?))
                }
                WriteAnswer::Invalid { message } => Err(StorageError::Validation(message)),
            }
        }
        .boxed()
    }

    /// A page of items, and the key of the last one when there are more.
    async fn page(
        &self,
        operation: &str,
        request: &impl Serialize,
        table: &TableKeyInfo,
    ) -> QueryResult {
        let page: PageAnswer = self.bridge.call(operation, request).await?;
        let items = page
            .items
            .iter()
            .map(|text| envelope::decode(text).map_err(internal))
            .collect::<Result<Vec<Item>, _>>()?;
        let last = items
            .last()
            .filter(|_| page.more)
            .map(|item| extract_key(item, &table.base_key_schema));
        Ok((items, last))
    }
}

fn is_some_and_not_empty<T>(list: &Option<Vec<T>>) -> bool {
    list.as_ref().is_some_and(|list| !list.is_empty())
}

fn condition_program(condition: Option<&Expr>, maps: &ExpressionMaps) -> Option<Program> {
    condition.map(|condition| Program::new(Some(condition), None, maps))
}

impl DataEngine for FokosEngine {
    fn put_item(
        &self,
        table: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        _stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let key = extract_key(&item, &table.base_key_schema);
        let program = condition_program(condition, maps);
        self.write(table, &key, Some(item), program, return_old, false)
            .map(|answer| Ok(answer?.0))
            .boxed()
    }

    fn get_item(
        &self,
        table: &TableKeyInfo,
        key: &Item,
        _options: ReadOptions,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let key = Key::new(table, key);
        let table = table.table_id.clone();
        async move {
            let request = Read {
                table: &table,
                key: key?,
            };
            let answer: ReadAnswer = self.bridge.call("get", &request).await?;
            item(answer.item)
        }
        .boxed()
    }

    fn delete_item(
        &self,
        table: &TableKeyInfo,
        key: &Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        _stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let program = condition_program(condition, maps);
        self.write(table, key, None, program, return_old, false)
            .map(|answer| Ok(answer?.0))
            .boxed()
    }

    fn update_item(
        &self,
        table: &TableKeyInfo,
        key: &Item,
        actions: &[UpdateAction],
        return_old: bool,
        return_new: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        _stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, ItemPairResult> {
        let update = Update {
            key: key.clone(),
            actions: actions.iter().map(Into::into).collect(),
            attribute_definitions: table.attribute_definitions.clone(),
            max_item_size_bytes: self.max_item_size_bytes,
        };
        let program = Program::new(condition, Some(update), maps);
        self.write(table, key, None, Some(program), return_old, return_new)
    }

    fn query(
        &self,
        table: &TableKeyInfo,
        condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        start: Option<&Item>,
        index_name: Option<&str>,
        _options: ReadOptions,
    ) -> BoxFuture<'_, QueryResult> {
        if index_name.is_some() {
            return refuse("secondary indexes");
        }
        let selection = Selection::new(table, condition, maps, forward, start);
        let table = table.clone();
        async move {
            let request = Query {
                table: &table.table_id,
                selection: selection?,
                forward,
                limit,
            };
            self.page("query", &request, &table).await
        }
        .boxed()
    }

    fn scan(
        &self,
        table: &TableKeyInfo,
        limit: Option<i64>,
        start: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
        _options: ReadOptions,
    ) -> BoxFuture<'_, QueryResult> {
        if index_name.is_some() {
            return refuse("secondary indexes");
        }
        let start = start.map(|start| Key::new(table, start)).transpose();
        let segment = segment
            .zip(total_segments)
            .map(|(index, total)| Segment { index, total });
        let table = table.clone();
        async move {
            let request = Scan {
                table: &table.table_id,
                limit,
                start: start?,
                segment,
            };
            self.page("scan", &request, &table).await
        }
        .boxed()
    }

    fn scan_key_in_segment(
        &self,
        table: &TableKeyInfo,
        key: &Item,
        segment: i64,
        total_segments: i64,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, Result<bool, StorageError>> {
        if index_name.is_some() {
            return refuse("secondary indexes");
        }
        let start = Key::new(table, key);
        let table = table.table_id.clone();
        async move {
            let request = InSegment {
                table: &table,
                start: start?,
                segment: Segment {
                    index: segment,
                    total: total_segments,
                },
            };
            let answer: InSegmentAnswer = self.bridge.call("in-segment", &request).await?;
            Ok(answer.in_segment)
        }
        .boxed()
    }

    fn transact_get_items(
        &self,
        _operations: &[TransactGetOp<'_>],
    ) -> BoxFuture<'_, Result<Vec<Option<Item>>, StorageError>> {
        refuse("transactions")
    }

    fn transact_write_items(
        &self,
        _operations: &[TransactWriteOp<'_>],
        _idempotency: Option<IdempotencyKey<'_>>,
    ) -> BoxFuture<'_, Result<TransactWriteImages, StorageError>> {
        refuse("transactions")
    }

    fn cleanup_expired_idempotency_tokens(
        &self,
        _max_age_seconds: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        async { Ok(0) }.boxed()
    }
}
