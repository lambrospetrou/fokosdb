//! Deletes the items of each deleted table.
//!
//! The bridge keeps one record for each table that a DeleteTable started to delete. The record stays
//! until the items are gone, so the cleanup continues after a restart of the server.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use extenddb_core::types::DescribeTableInput;
use extenddb_storage::error::StorageError;
use extenddb_storage::hooks::{
    ServerRuntimeHooks, ServingRegistrar, WorkerContext, sleep_or_shutdown,
};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use crate::bridge::Bridge;
use crate::engine::FokosEngine;

const INTERVAL: Duration = Duration::from_secs(60);

/// A table that a DeleteTable started to delete.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deleted {
    /// The `table_id` of ExtendDB, which is the name of the FokosDB table.
    pub table: String,
    pub account_id: String,
    pub table_name: String,
}

#[derive(Serialize)]
struct Record<'a> {
    catalog: &'a str,
    #[serde(flatten)]
    deleted: &'a Deleted,
}

#[derive(Serialize)]
struct Due<'a> {
    catalog: &'a str,
    /// Only the records of at least this age. The bridge compares with its own clock, which also made
    /// the time of the record.
    #[serde(rename = "minAgeMs")]
    min_age_ms: u128,
}

#[derive(Deserialize)]
struct DueAnswer {
    tables: Vec<Deleted>,
}

#[derive(Serialize)]
struct Destroy<'a> {
    catalog: &'a str,
    table: &'a str,
}

/// The answer of a request that returns nothing.
#[derive(Deserialize)]
struct Empty {}

impl Deleted {
    pub async fn record(&self, bridge: &Bridge, catalog: &str) -> Result<(), StorageError> {
        let record = Record {
            catalog,
            deleted: self,
        };
        let Empty {} = bridge.call("cleanup-add", &record).await?;
        Ok(())
    }
}

impl FokosEngine {
    async fn clean_up(&self, delay: Duration) -> Result<(), StorageError> {
        let due = Due {
            catalog: &self.catalog_id,
            min_age_ms: delay.as_millis(),
        };
        let due: DueAnswer = self.bridge.call("cleanup-list", &due).await?;
        for deleted in due.tables {
            match self.destroy_if_deleted(&deleted).await {
                Ok(true) => tracing::info!(table = deleted.table, "deleted the items of a table"),
                Ok(false) => {}
                // A later cycle continues.
                Err(error) => {
                    tracing::warn!(table = deleted.table, %error, "cannot delete the items of a table");
                }
            }
        }
        Ok(())
    }

    async fn destroy_if_deleted(&self, deleted: &Deleted) -> Result<bool, StorageError> {
        let describe = DescribeTableInput {
            table_name: deleted.table_name.clone(),
        };
        match self
            .sqlite
            .describe_table(&deleted.account_id, describe)
            .await
        {
            // The delete did not reach the catalog, or it did not end.
            Ok(table) if table.table_id == deleted.table => return Ok(false),
            // A new table has the name.
            Ok(_) | Err(StorageError::TableNotFound(_)) => {}
            Err(error) => return Err(error),
        }
        let request = Destroy {
            catalog: &self.catalog_id,
            table: &deleted.table,
        };
        let Empty {} = self.bridge.call("destroy", &request).await?;
        Ok(true)
    }
}

/// The hooks of the SQLite backend, and the cleanup.
pub struct Hooks {
    pub sqlite: Option<Box<dyn ServerRuntimeHooks>>,
    pub engine: Arc<FokosEngine>,
    pub delete_delay: Duration,
}

#[async_trait]
impl ServerRuntimeHooks for Hooks {
    async fn spawn_workers(&self, context: &WorkerContext) -> Vec<JoinHandle<()>> {
        let mut workers = match &self.sqlite {
            Some(sqlite) => sqlite.spawn_workers(context).await,
            None => Vec::new(),
        };
        let engine = self.engine.clone();
        let delay = self.delete_delay;
        let shutdown = context.shutdown.clone();
        workers.push(tokio::spawn(async move {
            loop {
                // A stop in the middle is safe: the record stays, and the next start continues.
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    result = engine.clean_up(delay) => {
                        if let Err(error) = result {
                            tracing::warn!(%error, "cannot read the deleted tables");
                        }
                    }
                }
                if !sleep_or_shutdown(&shutdown, INTERVAL).await {
                    return;
                }
            }
        }));
        workers
    }

    fn backend_info(&self) -> Option<String> {
        self.sqlite.as_ref()?.backend_info()
    }

    fn serving_registrar(&self) -> Option<Arc<dyn ServingRegistrar>> {
        self.sqlite.as_ref()?.serving_registrar()
    }
}
