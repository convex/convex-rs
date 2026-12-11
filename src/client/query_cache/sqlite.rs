//! Keeping the query cache's snapshot in a SQLite database. Compiled only
//! with the `sqlite` cargo feature.
use std::path::Path;

use anyhow::Context;
use parking_lot::Mutex;
use rusqlite::{
    Connection,
    OptionalExtension,
};

use super::QueryCacheStorage;

/// A [`QueryCacheStorage`] that keeps the snapshot in a SQLite database.
///
/// Each save is synced to disk and overwrites the previous snapshot's bytes
/// with zeros, so a signed-out user's results don't come back after a power
/// loss or stay readable in the file. On Unix, opening the file makes it
/// readable and writable only by its owner. The file isn't encrypted; see
/// [`QueryCacheStorage`] to protect it.
///
/// Only with the `sqlite` cargo feature, which links the system's SQLite, or
/// `sqlite-bundled`, which compiles SQLite into the client. Android needs
/// `sqlite-bundled`, since the NDK has no SQLite to link.
pub struct SqliteQueryCacheStorage {
    connection: Mutex<Connection>,
}

impl SqliteQueryCacheStorage {
    /// Open the database in the file at `path`, creating it if needed.
    ///
    /// `path` must name a file. SQLite's `:memory:` and `file:` URI
    /// filenames are rejected, because this would create a file with that
    /// literal name to set its permissions.
    pub fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let name = path.to_string_lossy();
        anyhow::ensure!(
            !name.is_empty() && name != ":memory:" && !name.starts_with("file:"),
            "query cache database {path:?} isn't a file path"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::{
                OpenOptionsExt,
                PermissionsExt,
            };
            // SQLite gives its journal file the database's permissions.
            let created = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path);
            match created {
                // Closing a database file that is already open through SQLite
                // in this process would release SQLite's locks on it, so
                // `create_new` doesn't open one that exists.
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {},
                result => {
                    result.with_context(|| format!("creating query cache database {path:?}"))?;
                },
            }
            // `mode` only applies to a file this call creates.
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).with_context(
                || format!("restricting query cache database {path:?} to its owner"),
            )?;
        }
        let connection = Connection::open(path)
            .with_context(|| format!("opening query cache database {path:?}"))?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        connection.pragma_update(None, "secure_delete", "ON")?;
        connection.execute(
            "CREATE TABLE IF NOT EXISTS query_cache (id INTEGER PRIMARY KEY, snapshot BLOB NOT \
             NULL)",
            [],
        )?;
        Ok(Self {
            connection: Mutex::new(connection),
        })
    }
}

impl QueryCacheStorage for SqliteQueryCacheStorage {
    fn load(&self) -> anyhow::Result<Option<Vec<u8>>> {
        Ok(self
            .connection
            .lock()
            .query_row("SELECT snapshot FROM query_cache WHERE id = 0", [], |row| {
                row.get(0)
            })
            .optional()?)
    }

    fn save(&self, snapshot: &[u8]) -> anyhow::Result<()> {
        self.connection.lock().execute(
            "INSERT OR REPLACE INTO query_cache (id, snapshot) VALUES (0, ?1)",
            [snapshot],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "convex-query-cache-test-{name}-{}.sqlite",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn test_replaced_snapshot_is_erased_from_the_file() -> anyhow::Result<()> {
        let path = temp_path("erased");
        let storage = SqliteQueryCacheStorage::open(&path)?;
        storage.save("alice's message ".repeat(2000).as_bytes())?;
        storage.save(b"empty")?;
        drop(storage);
        let file = std::fs::read(&path)?;
        assert!(!String::from_utf8_lossy(&file).contains("alice's message"));
        std::fs::remove_file(&path)?;
        Ok(())
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> anyhow::Result<u32> {
        use std::os::unix::fs::PermissionsExt;
        Ok(std::fs::metadata(path)?.permissions().mode() & 0o777)
    }

    #[test]
    fn test_sqlite_storage_keeps_the_last_snapshot() -> anyhow::Result<()> {
        let path = temp_path("snapshot");
        let storage = SqliteQueryCacheStorage::open(&path)?;
        assert_eq!(storage.load()?, None);
        storage.save(b"one")?;
        storage.save(b"two")?;
        #[cfg(unix)]
        assert_eq!(mode(&path)?, 0o600);
        drop(storage);
        assert_eq!(
            SqliteQueryCacheStorage::open(&path)?.load()?,
            Some(b"two".to_vec())
        );
        std::fs::remove_file(&path)?;
        Ok(())
    }

    #[test]
    fn test_sqlite_storage_rejects_sqlite_special_filenames() {
        for name in ["", ":memory:", "file:query-cache.sqlite?mode=memory"] {
            assert!(SqliteQueryCacheStorage::open(name).is_err(), "{name:?}");
            assert!(!Path::new(name).exists(), "{name:?} was created");
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_sqlite_storage_restricts_an_existing_file_to_its_owner() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let path = temp_path("mode");
        std::fs::write(&path, b"")?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))?;

        let storage = SqliteQueryCacheStorage::open(&path)?;
        assert_eq!(mode(&path)?, 0o600);
        drop(storage);
        std::fs::remove_file(&path)?;
        Ok(())
    }
}
