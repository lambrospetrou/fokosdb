//! The ExtendDB server with FokosDB as its item storage.
//!
//! The SQLite backend of ExtendDB keeps the catalog: the tables, the users, and the settings. The
//! engine of this crate sends each item operation to the bridge Worker.

mod bootstrapper;
mod bridge;
mod cleanup;
mod config;
mod delegate;
mod engine;
mod keys;
mod query;

use std::pin::Pin;
use std::sync::Arc;

use extenddb_storage::config::StorageConfig;
use extenddb_storage::server_components::{
    BackendError, ServerComponents, ServerComponentsOptions,
};

fn server_components(
    config: &(dyn StorageConfig + 'static),
    region: &str,
    options: ServerComponentsOptions,
) -> Pin<Box<dyn Future<Output = Result<ServerComponents, BackendError>> + Send>> {
    let config = config
        .as_any()
        .downcast_ref::<config::FokosConfig>()
        .expect("config::deserialize makes each configuration of this backend");
    let max_item_size_bytes = options.max_item_size_bytes;
    let delete_delay = config.delete_delay;
    let bridge = config.bridge();
    let sqlite =
        (extenddb_storage_sqlite::backend().server_components)(&*config.catalog, region, options);
    Box::pin(async move {
        let bridge = Arc::new(bridge.map_err(BackendError::InitializationFailed)?);
        let mut components = sqlite.await?;
        let engine = Arc::new(
            engine::FokosEngine::new(components.engine, bridge.clone(), max_item_size_bytes)
                .await
                .map_err(|e| BackendError::InitializationFailed(e.to_string()))?,
        );
        components.engine = engine.clone();
        components.runtime_hooks = Some(Box::new(cleanup::Hooks {
            sqlite: components.runtime_hooks,
            engine,
            delete_delay,
        }));
        Ok(components)
    })
}

fn main() -> anyhow::Result<()> {
    extenddb_storage::set_backend(extenddb_storage::Backend {
        name: config::NAME,
        bootstrapper: bootstrapper::create,
        storage_config: config::deserialize,
        server_components,
        ..extenddb_storage_sqlite::backend()
    })?;
    extenddb_app::run(extenddb_app::BuildInfo {
        version: env!("CARGO_PKG_VERSION"),
        git_hash: "unknown",
        build_time: "unknown",
        test_hooks_enabled: false,
    })
}
