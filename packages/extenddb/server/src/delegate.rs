//! The storage traits that the SQLite engine of ExtendDB serves, because they need only the catalog. A
//! method that needs the items is an override, in `engine`.
//!
//! A trait of ExtendDB can give a method a default body. The compiler does not report such a method when
//! it is not here, and the default can differ from the SQLite engine. So compare each list with its
//! trait when the version of ExtendDB changes.

use std::time::Duration;

use extenddb_core::backup_format::*;
use extenddb_core::types::*;
use extenddb_storage::backup_catalog::*;
use extenddb_storage::error::StorageError;
use extenddb_storage::restore_engine::*;
use extenddb_storage::snapshot::*;
use extenddb_storage::*;
use futures::future::BoxFuture;
use futures::stream::BoxStream;

use crate::engine::{FokosEngine, refuse};

/// Implements a trait of `FokosEngine`: the methods in the braces as they are, and each method after
/// them with a call of the same method of the SQLite engine.
macro_rules! delegate {
    (impl $trait:ident { $($own:item)* } $(
        fn $name:ident $(<$generic:lifetime>)? (& $($life:lifetime)? self $(, $arg:ident: $type:ty)*) -> $result:ty;
    )*) => {
        impl $trait for FokosEngine {
            $($own)*
            $(fn $name $(<$generic>)? (& $($life)? self $(, $arg: $type)*) -> $result {
                $trait::$name(&*self.sqlite $(, $arg)*)
            })*
        }
    };
}

delegate! {
    impl TableEngine {
        fn create_table(&self, account_id: &str, input: CreateTableInput) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
            self.create_table(account_id, input)
        }
        fn update_table(&self, account_id: &str, input: UpdateTableInput) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
            self.update_table(account_id, input)
        }
        fn delete_table(&self, account_id: &str, input: DeleteTableInput) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
            self.delete_table(account_id, input)
        }
    }
    fn describe_table(&self, account_id: &str, input: DescribeTableInput) -> BoxFuture<'_, Result<TableDescription, StorageError>>;
    fn list_tables(&self, account_id: &str, input: ListTablesInput) -> BoxFuture<'_, Result<ListTablesOutput, StorageError>>;
    fn table_key_info(&self, account_id: &str, table_name: &str) -> BoxFuture<'_, Result<TableKeyInfo, StorageError>>;
    fn index_info(&self, account_id: &str, table_name: &str, index_name: &str) -> BoxFuture<'_, Result<IndexInfo, StorageError>>;
    fn index_info_by_table_id(&self, table_id: &str, index_name: &str) -> BoxFuture<'_, Result<IndexInfo, StorageError>>;
}

delegate! {
    impl MetadataEngine {
        fn update_ttl(&self, account_id: &str, table_name: &str, attribute_name: &str, enabled: bool) -> BoxFuture<'_, Result<(), StorageError>> {
            if enabled {
                // The engine reports `Unsupported` from this method as an internal error.
                return Box::pin(async { Err(StorageError::Validation("The FokosDB backend does not support time to live".to_owned())) });
            }
            self.sqlite.update_ttl(account_id, table_name, attribute_name, enabled)
        }
    }
    fn describe_ttl(&self, account_id: &str, table_name: &str) -> BoxFuture<'_, Result<TimeToLiveDescription, StorageError>>;
    fn tag_resource(&self, arn: &str, tags: &[Tag]) -> BoxFuture<'_, Result<(), StorageError>>;
    fn untag_resource(&self, arn: &str, tag_keys: &[String]) -> BoxFuture<'_, Result<(), StorageError>>;
    fn list_tags(&self, arn: &str) -> BoxFuture<'_, Result<Vec<Tag>, StorageError>>;
    fn tables_with_ttl(&self, account_id: &str) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>>;
    fn all_tables_with_ttl(&self) -> BoxFuture<'_, Result<Vec<TtlTableInfo>, StorageError>>;
    fn all_tables_with_ttl_index_ready(&self) -> BoxFuture<'_, Result<Vec<TtlTableInfo>, StorageError>>;
    fn create_ttl_index(&self, account_id: &str, table_name: &str, ttl_attribute: &str) -> BoxFuture<'_, Result<(), StorageError>>;
    fn drop_ttl_index(&self, account_id: &str, table_name: &str, ttl_attribute: &str) -> BoxFuture<'_, Result<(), StorageError>>;
    fn find_expired_items_indexed(&self, account_id: &str, table_name: &str, ttl_attribute: &str, limit: usize) -> BoxFuture<'_, Result<Vec<Item>, StorageError>>;
    fn refresh_table_size(&self, account_id: &str, table_name: &str) -> BoxFuture<'_, Result<(), StorageError>>;
    fn list_active_table_names(&self, account_id: &str) -> BoxFuture<'_, Result<Vec<String>, StorageError>>;
    fn all_active_tables(&self) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>>;
}

delegate! {
    impl StreamEngine {}
    fn write_stream_record(&self, account_id: &str, record: &StreamRecord, shard_id: &str, table_name: &str) -> BoxFuture<'_, Result<(), StorageError>>;
    fn get_stream_records(&self, account_id: &str, stream_arn: &str, shard_id: &str, after_sequence: Option<&str>, limit: i64) -> BoxFuture<'_, StreamRecordsResult>;
    fn describe_stream(&self, account_id: &str, input: &DescribeStreamInput) -> BoxFuture<'_, Result<StreamDescription, StorageError>>;
    fn list_streams(&self, account_id: &str, table_name: Option<&str>, limit: i64, exclusive_start_stream_arn: Option<&str>) -> BoxFuture<'_, StreamListResult>;
    fn cleanup_expired_stream_records(&self, retention_hours: i64) -> BoxFuture<'_, Result<u64, StorageError>>;
    fn assign_shard(&self, account_id: &str, table_name: &str, partition_key: &str) -> BoxFuture<'_, Result<String, StorageError>>;
    fn next_sequence_number(&self, shard_id: &str) -> BoxFuture<'_, Result<String, StorageError>>;
    fn sequence_number_width(&self) -> usize;
    fn validate_shard(&self, account_id: &str, stream_arn: &str, shard_id: &str) -> BoxFuture<'_, Result<Option<String>, StorageError>>;
    fn latest_sequence_number(&self, shard_id: &str) -> BoxFuture<'_, Result<Option<String>, StorageError>>;
    fn first_sequence_number_at_or_after(&self, shard_id: &str, at_ms: i64) -> BoxFuture<'_, Result<Option<String>, StorageError>>;
}

delegate! {
    impl WorkerStore {}
    fn process_control_plane_transitions(&self) -> BoxFuture<'_, Result<Vec<(String, &'static str)>, StorageError>>;
}

delegate! {
    impl BackupCatalog {
        fn claim_backup<'a>(&'a self, _row: &'a BackupRow) -> BoxFuture<'a, Result<Box<dyn JobClaim>, StorageError>> {
            refuse("backups")
        }
        fn claim_restore<'a>(&'a self, _account_id: &'a str, _input: CreateTableInput, _registration: &'a RestoreRegistrationRow) -> BoxFuture<'a, Result<RestoreRegistered, StorageError>> {
            refuse("backups")
        }
    }
    fn catalog_id(&self) -> BoxFuture<'_, Result<String, StorageError>>;
    fn insert_backup_row<'a>(&'a self, row: &'a BackupRow) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn list_backup_rows<'a>(&'a self, status: Option<BackupStatus>, store: &'a StoreIdentity) -> BoxStream<'a, Result<BackupRow, StorageError>>;
    fn list_backup_rows_by_root<'a>(&'a self, store_kind: StoreKind, store_root: &'a str, status: Option<BackupStatus>) -> BoxStream<'a, Result<BackupRow, StorageError>>;
    fn newest_available_backup_row<'a>(&'a self, store: &'a StoreIdentity) -> BoxFuture<'a, Result<Option<BackupRow>, StorageError>>;
    fn list_account_backup_rows<'a>(&'a self, account_id: &'a str, table_name: Option<&'a str>, bounds: &'a TimeBounds) -> BoxStream<'a, Result<BackupRow, StorageError>>;
    fn read_backup_row<'a>(&'a self, arn: &'a BackupArn) -> BoxFuture<'a, Result<Option<BackupRow>, StorageError>>;
    fn row_holding_backup_id<'a>(&'a self, backup_id: &'a str) -> BoxFuture<'a, Result<Option<BackupRow>, StorageError>>;
    fn start_backup_delete<'a>(&'a self, key: &'a BackupKey) -> BoxFuture<'a, Result<DeleteStart, StorageError>>;
    fn set_backup_deleted<'a>(&'a self, key: &'a BackupKey) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn remove_backup_row<'a>(&'a self, key: &'a BackupKey, store_kind: StoreKind, store_root: &'a str) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn forget_available_backup_row<'a>(&'a self, key: &'a BackupKey) -> BoxFuture<'a, Result<ForgetRow, StorageError>>;
    fn rewrite_store<'a>(&'a self, from_kind: StoreKind, from_root: &'a str, keys: &'a [BackupKey], to: &'a StoreIdentity) -> BoxFuture<'a, Result<u64, StorageError>>;
    fn rewrite_store_runs_key_by_key(&self) -> bool;
    fn remove_dead_creating_backup_row<'a>(&'a self, key: &'a BackupKey, stale_after: Duration) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn claim_dead_backup<'a>(&'a self, key: &'a BackupKey, stale_after: Duration) -> BoxFuture<'a, Result<Option<Box<dyn JobClaim>>, StorageError>>;
    fn list_backup_rows_older_than<'a>(&'a self, status: BackupStatus, store: &'a StoreIdentity, clock: StaleClock, age: Duration) -> BoxStream<'a, Result<BackupRow, StorageError>>;
    fn sweep_restore_registrations(&self) -> BoxFuture<'_, Result<Vec<String>, StorageError>>;
    fn backup_in_use<'a>(&'a self, key: &'a BackupKey) -> BoxFuture<'a, Result<Option<String>, StorageError>>;
    fn remove_restore_target<'a>(&'a self, key: &'a RestoreTargetKey) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn remove_restore_target_exclusive<'a>(&'a self, key: &'a RestoreTargetKey) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn list_dead_restore_jobs(&self, stale_after: Duration) -> BoxFuture<'_, Result<Vec<RestoreJobRow>, StorageError>>;
    fn list_running_restore_jobs(&self) -> BoxFuture<'_, Result<Vec<RestoreJobRow>, StorageError>>;
    fn fail_restore_job<'a>(&'a self, key: &'a RestoreTargetKey, owner_generation: u64, heartbeat_at: f64, reason: &'a str) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn claim_restore_dead<'a>(&'a self, key: &'a RestoreTargetKey, stale_after: Duration, spool_host: Option<&'a str>) -> BoxFuture<'a, Result<Option<Box<dyn JobClaim>>, StorageError>>;
    fn read_restore_job<'a>(&'a self, key: &'a RestoreTargetKey) -> BoxFuture<'a, Result<Option<RestoreJobRow>, StorageError>>;
    fn list_restore_jobs<'a>(&'a self, status: Option<JobStatus>) -> BoxFuture<'a, Result<Vec<RestoreJobRow>, StorageError>>;
    fn read_store_ids<'a>(&'a self, store_kind: StoreKind, store_root: &'a str) -> BoxFuture<'a, Result<Vec<String>, StorageError>>;
    fn summarize_store_roots(&self) -> BoxFuture<'_, Result<Vec<StoreRootCount>, StorageError>>;
    fn summary_counts_status_entries(&self) -> bool;
    fn remove_orphan_status_entries<'a>(&'a self, store_kind: StoreKind, store_root: &'a str) -> BoxFuture<'a, Result<StatusEntrySweep, StorageError>>;
    fn maintenance_claim<'a>(&'a self, holder: &'a str, stale_after: Duration) -> BoxFuture<'a, Result<Box<dyn MaintenanceClaim>, StorageError>>;
    fn check_maintenance_claim(&self, stale_after: Duration) -> BoxFuture<'_, Result<bool, StorageError>>;
}

delegate! {
    impl LegacyBackupReader {
        fn create(&self, _account_id: &str, _table_name: &str, _backup_name: &str, _permit: JobPermit) -> BoxFuture<'_, Result<BackupDetails, StorageError>> {
            refuse("backups")
        }
        fn restore(&self, _account_id: &str, _request: RestoreRequest, _permit: JobPermit) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
            refuse("backups")
        }
    }
    fn describe(&self, account_id: &str, backup_arn: &str) -> BoxFuture<'_, Result<BackupDescription, StorageError>>;
    fn list(&self, account_id: &str, table_name: Option<&str>) -> BoxFuture<'_, Result<Vec<BackupSummary>, StorageError>>;
    fn delete(&self, account_id: &str, backup_arn: &str) -> BoxFuture<'_, Result<BackupDescription, StorageError>>;
    fn restore_source(&self, account_id: &str, backup_arn: &str) -> BoxFuture<'_, Result<BackupRestoreSource, StorageError>>;
    fn abandoned_creating_backups(&self, stale_after: Duration) -> BoxFuture<'_, Result<Vec<AbandonedLegacyBackup>, StorageError>>;
    fn delete_fenced<'a>(&'a self, _account_id: &'a str, backup_arn: &'a str) -> BoxFuture<'a, Result<(), StorageError>>;
    fn list_all(&self) -> BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>>;
    fn list_deleted(&self) -> BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>>;
    fn holder_status<'a>(&'a self, account_id: &'a str, backup_arn: &'a str) -> BoxFuture<'a, Result<Option<BackupStatus>, StorageError>>;
    fn finish_replacement<'a>(&'a self, account_id: &'a str, backup_arn: &'a str) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn remove_deleted<'a>(&'a self, account_id: &'a str, backup_arn: &'a str) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn items(&self, account_id: &str, backup_arn: &str) -> BoxFuture<'_, Result<LegacyBackupItems, StorageError>>;
    fn replace_with_index_row<'a>(&'a self, row: &'a BackupRow) -> BoxFuture<'a, Result<Replaced, StorageError>>;
}

delegate! {
    impl RestoreEngine {}
    fn bulk_load<'a>(&'a self, target: &'a RestoreTargetKey, claim: &'a dyn JobClaim, file: BulkLoadFile, items: BoxStream<'a, Result<Item, StorageError>>) -> BoxFuture<'a, Result<u64, StorageError>>;
    fn finish_restore<'a>(&'a self, target: &'a RestoreTargetKey, claim: &'a dyn JobClaim, item_count: u64, size_bytes: u64) -> BoxFuture<'a, Result<Finished, StorageError>>;
    fn count_restore_target<'a>(&'a self, key: &'a RestoreTargetKey) -> BoxFuture<'a, Result<u64, StorageError>>;
    fn restore_target_ready<'a>(&'a self, key: &'a RestoreTargetKey) -> BoxFuture<'a, Result<bool, StorageError>>;
    fn read_restore_progress<'a>(&'a self, key: &'a RestoreTargetKey) -> BoxFuture<'a, Result<Vec<(u32, u64)>, StorageError>>;
    fn sweep_restore_progress<'a>(&'a self, running: &'a [String]) -> BoxFuture<'a, Result<u64, StorageError>>;
}

delegate! {
    impl SnapshotEngine {
        fn open_table_snapshot(&self, _account_id: &str, _table_name: &str) -> BoxFuture<'_, Result<TableSnapshot, StorageError>> {
            refuse("table snapshots")
        }
    }
}
