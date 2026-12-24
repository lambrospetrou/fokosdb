//! The section `[storage.fokosdb]`.

use std::any::Any;
use std::path::{Path, PathBuf};
use std::time::Duration;

use extenddb_storage::config::{StorageConfig, parse_table, string_coerce};
use serde::Deserialize;

use crate::bridge::Bridge;

pub const NAME: &str = "fokosdb";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Section {
    /// The database file of the catalog, and its connection pool: the options of `[storage.sqlite]`.
    path: Option<toml::Value>,
    pool_size: Option<toml::Value>,
    /// The URL of the bridge Worker.
    bridge_url: String,
    /// The name of the environment variable that holds the secret of the bridge.
    #[serde(default = "default_secret_env")]
    secret_env: String,
    /// The time from DeleteTable to the delete of the items. It must be longer than the time for which
    /// ExtendDB caches the data of a table, because a write can use the cached data until then.
    #[serde(
        default = "default_delete_delay_seconds",
        deserialize_with = "string_coerce::u32"
    )]
    delete_delay_seconds: u32,
}

fn default_secret_env() -> String {
    "FOKOSDB_BRIDGE_SECRET".to_owned()
}

fn default_delete_delay_seconds() -> u32 {
    120
}

#[derive(Debug)]
pub struct FokosConfig {
    /// The configuration of the SQLite backend, for the catalog.
    pub catalog: Box<dyn StorageConfig>,
    pub delete_delay: Duration,
    bridge_url: String,
    secret_env: String,
}

impl FokosConfig {
    pub fn bridge(&self) -> Result<Bridge, String> {
        let secret = std::env::var(&self.secret_env)
            .ok()
            .filter(|secret| !secret.is_empty())
            .ok_or_else(|| {
                format!(
                    "the environment variable {} must hold the secret of the FokosDB bridge",
                    self.secret_env
                )
            })?;
        Bridge::new(&self.bridge_url, &secret)
    }
}

pub fn deserialize(table: &toml::Table) -> Result<Box<dyn StorageConfig>, String> {
    let section: Section = parse_table(table, NAME)?;
    let mut sqlite = toml::Table::new();
    for (name, value) in [("path", section.path), ("pool_size", section.pool_size)] {
        if let Some(value) = value {
            sqlite.insert(name.to_owned(), value);
        }
    }
    Ok(Box::new(FokosConfig {
        catalog: extenddb_storage_sqlite::config::deserialize_config(&sqlite)?,
        delete_delay: Duration::from_secs(section.delete_delay_seconds.into()),
        bridge_url: section.bridge_url,
        secret_env: section.secret_env,
    }))
}

impl StorageConfig for FokosConfig {
    fn connection_config(&self) -> &str {
        self.catalog.connection_config()
    }

    fn max_connections(&self) -> u32 {
        self.catalog.max_connections()
    }

    fn max_catalog_connections(&self) -> u32 {
        self.catalog.max_catalog_connections()
    }

    fn database_file(&self) -> Option<PathBuf> {
        self.catalog.database_file()
    }

    fn database_location(&self) -> Result<Option<PathBuf>, String> {
        self.catalog.database_location()
    }

    fn make_paths_absolute(&mut self, cwd: &Path) {
        self.catalog.make_paths_absolute(cwd);
    }

    fn clone_box(&self) -> Box<dyn StorageConfig> {
        Box::new(Self {
            catalog: self.catalog.clone_box(),
            delete_delay: self.delete_delay,
            bridge_url: self.bridge_url.clone(),
            secret_env: self.secret_env.clone(),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_section_has_the_catalog_options_and_the_bridge_options() {
        let table = "path = \"/data/catalog.sqlite\"\npool_size = 4\nbridge_url = \"http://localhost:1\"\ndelete_delay_seconds = \"5\""
            .parse()
            .unwrap();
        let config = deserialize(&table).unwrap();
        assert_eq!(config.connection_config(), "/data/catalog.sqlite");
        assert_eq!(config.max_connections(), 4);
        let config = config.as_any().downcast_ref::<FokosConfig>().unwrap();
        assert_eq!(config.delete_delay, Duration::from_secs(5));
        assert_eq!(config.secret_env, "FOKOSDB_BRIDGE_SECRET");
    }

    #[test]
    fn a_missing_url_and_an_unknown_option_are_refused() {
        assert!(
            deserialize(&toml::Table::new())
                .unwrap_err()
                .contains("bridge_url")
        );
        let table = "bridge_url = \"http://localhost:1\"\nsecret = \"x\""
            .parse()
            .unwrap();
        assert!(deserialize(&table).is_err());
    }
}
