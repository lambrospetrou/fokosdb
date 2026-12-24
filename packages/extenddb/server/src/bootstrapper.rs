//! `extenddb init` and the other commands that create or remove the catalog. The catalog is the one of
//! the SQLite backend, and only its section in the configuration file has another name.

use async_trait::async_trait;
use extenddb_storage::bootstrapper::{AdminBootstrapResult, Bootstrapper};
use extenddb_storage::error::StorageError;
use extenddb_storage::management_store::OpResult;
use extenddb_storage::migrations::{HeldLock, Target};
use futures::future::BoxFuture;

use crate::config::NAME;

struct FokosBootstrapper(Box<dyn Bootstrapper>);

/// `--sqlite-path` names the file, as in the SQLite backend. Else the configuration file names it.
pub fn create(
    config_path: String,
    mut cli_args: Vec<String>,
) -> BoxFuture<'static, Result<Box<dyn Bootstrapper>, StorageError>> {
    Box::pin(async move {
        if let Some(path) = catalog_path(&config_path)? {
            // The first occurrence of an option counts, so one from the command line stays in effect.
            cli_args.extend(["--sqlite-path".to_owned(), path]);
        }
        let sqlite =
            (extenddb_storage_sqlite::backend().bootstrapper)(config_path, cli_args).await?;
        Ok(Box::new(FokosBootstrapper(sqlite)) as Box<dyn Bootstrapper>)
    })
}

fn catalog_path(config_path: &str) -> Result<Option<String>, StorageError> {
    if !std::path::Path::new(config_path).exists() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(config_path)
        .map_err(|e| StorageError::Internal(format!("read config {config_path}: {e}")))?;
    let config = extenddb_storage::config::redact::parse_toml(&text)
        .map_err(|e| StorageError::Internal(format!("parse config {config_path}: {e}")))?;
    let path = config
        .get("storage")
        .and_then(|storage| storage.get(NAME))
        .and_then(|section| section.get("path"))
        .and_then(|path| path.as_str());
    Ok(path.map(ToOwned::to_owned))
}

#[async_trait]
impl Bootstrapper for FokosBootstrapper {
    fn generate_backend_config_section(&self) -> String {
        let section = self.0.generate_backend_config_section();
        let section = section.replace("[storage.sqlite]", &format!("[storage.{NAME}]"));
        format!(
            "{section}\n\
             # The URL of the bridge Worker.\n\
             bridge_url = \"http://127.0.0.1:8787\"\n\
             # The environment variable that holds the secret of the bridge.\n\
             secret_env = \"FOKOSDB_BRIDGE_SECRET\""
        )
    }

    async fn ensure_app_user(&self) -> OpResult<()> {
        self.0.ensure_app_user().await
    }
    async fn grant_app_role_to_admin(&self) -> OpResult<()> {
        self.0.grant_app_role_to_admin().await
    }
    async fn create_catalog_db(&self) -> OpResult<()> {
        self.0.create_catalog_db().await
    }
    async fn create_data_db(&self) -> OpResult<()> {
        self.0.create_data_db().await
    }
    async fn record_data_connection(&self) -> OpResult<()> {
        self.0.record_data_connection().await
    }
    async fn bootstrap_encryption_key(&self) -> OpResult<()> {
        self.0.bootstrap_encryption_key().await
    }
    async fn bootstrap_default_account(&self) -> OpResult<()> {
        self.0.bootstrap_default_account().await
    }
    async fn bootstrap_admin_user(
        &self,
        env_user: Option<&str>,
        env_password: Option<&str>,
    ) -> OpResult<AdminBootstrapResult> {
        self.0.bootstrap_admin_user(env_user, env_password).await
    }
    async fn has_admin_user(&self) -> OpResult<bool> {
        self.0.has_admin_user().await
    }
    async fn list_table_names(&self) -> OpResult<Vec<String>> {
        self.0.list_table_names().await
    }
    async fn get_data_db_name(&self) -> OpResult<Option<String>> {
        self.0.get_data_db_name().await
    }
    async fn drop_databases(&self, data_db: &str) -> OpResult<()> {
        self.0.drop_databases(data_db).await
    }
    fn catalog_database_name(&self) -> String {
        self.0.catalog_database_name()
    }
    fn endpoint_info(&self) -> String {
        self.0.endpoint_info()
    }
    fn catalog_connection_url(&self) -> String {
        self.0.catalog_connection_url()
    }
    fn init_target(&self) -> Target {
        self.0.init_target()
    }
    fn hold(&self, lock: &HeldLock) {
        self.0.hold(lock);
    }
}
