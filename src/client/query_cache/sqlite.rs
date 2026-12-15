//! Keeping the query cache's snapshot in a SQLite database. Compiled only
//! with the `sqlite` cargo feature.
use std::{
    io::ErrorKind,
    path::{
        Path,
        PathBuf,
    },
};

use anyhow::Context;
use parking_lot::Mutex;
use rusqlite::{
    Connection,
    ErrorCode,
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
    path: PathBuf,
    /// Set by the first `load` or `save` that succeeds.
    connection: Mutex<Option<Connection>>,
}

impl SqliteQueryCacheStorage {
    /// Keep the snapshot in the database file at `path`, which only this
    /// storage should use.
    ///
    /// This doesn't open the file. `load` and `save` do, creating it and its
    /// directory if needed. The client works without a query cache until
    /// `load` can open it. If the file is damaged or isn't a database, `load`
    /// or `save` deletes it and creates another. So does a `save` before
    /// `load` has opened the file, if it can't open it: the client saves then
    /// only to replace results that may be another user's.
    ///
    /// `path` must name a file. SQLite's `:memory:` and `file:` URI
    /// filenames are rejected, because `load` would create a file with that
    /// literal name to set its permissions.
    pub fn new(path: impl Into<PathBuf>) -> anyhow::Result<Self> {
        let path = path.into();
        let name = path.to_string_lossy();
        anyhow::ensure!(
            !name.is_empty() && name != ":memory:" && !name.starts_with("file:"),
            "query cache database {path:?} isn't a file path"
        );
        Ok(Self {
            path,
            connection: Mutex::new(None),
        })
    }
}

impl QueryCacheStorage for SqliteQueryCacheStorage {
    fn load(&self) -> anyhow::Result<Option<Vec<u8>>> {
        let mut connection = self.connection.lock();
        if let Some(connection) = &*connection {
            return read_snapshot(connection);
        }
        let open_and_read = || {
            let opened = open_database(&self.path)?;
            let snapshot = read_snapshot(&opened)?;
            anyhow::Ok((opened, snapshot))
        };
        let (opened, snapshot) = open_and_read().or_else(|e| {
            if !is_damaged(&e) {
                return Err(e);
            }
            tracing::warn!("Deleting the query cache, because its database is damaged: {e:?}");
            delete_database(&self.path)?;
            open_and_read()
        })?;
        *connection = Some(opened);
        Ok(snapshot)
    }

    fn save(&self, snapshot: &[u8]) -> anyhow::Result<()> {
        let mut connection = self.connection.lock();
        let open_and_write = || {
            let opened = open_database(&self.path)?;
            write_snapshot(&opened, snapshot)?;
            anyhow::Ok(opened)
        };
        if let Some(open) = &*connection {
            let error = match write_snapshot(open, snapshot) {
                Err(e) if is_damaged(&e) => e,
                written => return written,
            };
            // A damaged page that `load` didn't read, such as a free one,
            // fails every write, which would leave the results of a user who
            // signed out in the file for the next run.
            tracing::warn!("Deleting the query cache, because its database is damaged: {error:?}");
            *connection = None;
            delete_database(&self.path)?;
            *connection = Some(open_and_write()?);
            return Ok(());
        }
        // The client calls `save` before `load` has succeeded only to replace
        // results that may be another user's, so a file that can't be opened
        // is deleted rather than left for a later run to read.
        let opened = open_and_write().or_else(|e| {
            tracing::warn!("Deleting the query cache, which can't be opened to replace it: {e:?}");
            delete_database(&self.path)?;
            open_and_write()
        })?;
        *connection = Some(opened);
        Ok(())
    }
}

/// Opens the database in the file at `path`, creating the file and its
/// directory if needed.
fn open_database(path: &Path) -> anyhow::Result<Connection> {
    // `set_permissions` below would make a directory unusable.
    anyhow::ensure!(
        !path.is_dir(),
        "query cache database {path:?} is a directory"
    );
    if let Some(directory) = path.parent() {
        std::fs::create_dir_all(directory)
            .with_context(|| format!("creating query cache directory {directory:?}"))?;
    }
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
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {},
            result => {
                result.with_context(|| format!("creating query cache database {path:?}"))?;
            },
        }
        // `mode` only applies to a file this call creates.
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("restricting query cache database {path:?} to its owner"))?;
    }
    let connection =
        Connection::open(path).with_context(|| format!("opening query cache database {path:?}"))?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    connection.pragma_update(None, "secure_delete", "ON")?;
    connection.execute(
        "CREATE TABLE IF NOT EXISTS query_cache (id INTEGER PRIMARY KEY, snapshot BLOB NOT NULL)",
        [],
    )?;
    Ok(connection)
}

/// Whether SQLite could read the database file, but its contents are damaged
/// or not a database. A later `load` would then fail too, unlike when the file
/// can't be opened or read for now.
fn is_damaged(error: &anyhow::Error) -> bool {
    let code = error
        .downcast_ref::<rusqlite::Error>()
        .and_then(rusqlite::Error::sqlite_error_code);
    matches!(
        code,
        Some(ErrorCode::NotADatabase | ErrorCode::DatabaseCorrupt)
    )
}

/// Deletes the database file at `path` and the journal that SQLite leaves next
/// to it when a save is interrupted. The journal can hold the same results.
fn delete_database(path: &Path) -> anyhow::Result<()> {
    let mut journal = path.as_os_str().to_owned();
    journal.push("-journal");
    for file in [Path::new(&journal), path] {
        match std::fs::remove_file(file) {
            Err(e) if e.kind() == ErrorKind::NotFound => {},
            result => result.with_context(|| format!("deleting {file:?}"))?,
        }
    }
    Ok(())
}

fn read_snapshot(connection: &Connection) -> anyhow::Result<Option<Vec<u8>>> {
    Ok(connection
        .query_row("SELECT snapshot FROM query_cache WHERE id = 0", [], |row| {
            row.get(0)
        })
        .optional()?)
}

fn write_snapshot(connection: &Connection, snapshot: &[u8]) -> anyhow::Result<()> {
    connection.execute(
        "INSERT OR REPLACE INTO query_cache (id, snapshot) VALUES (0, ?1)",
        [snapshot],
    )?;
    Ok(())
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
        let storage = SqliteQueryCacheStorage::new(&path)?;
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
        let storage = SqliteQueryCacheStorage::new(&path)?;
        assert_eq!(storage.load()?, None);
        storage.save(b"one")?;
        storage.save(b"two")?;
        #[cfg(unix)]
        assert_eq!(mode(&path)?, 0o600);
        drop(storage);
        assert_eq!(
            SqliteQueryCacheStorage::new(&path)?.load()?,
            Some(b"two".to_vec())
        );
        std::fs::remove_file(&path)?;
        Ok(())
    }

    #[test]
    fn test_sqlite_storage_rejects_sqlite_special_filenames() {
        for name in ["", ":memory:", "file:query-cache.sqlite?mode=memory"] {
            assert!(SqliteQueryCacheStorage::new(name).is_err(), "{name:?}");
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

        SqliteQueryCacheStorage::new(&path)?.load()?;
        assert_eq!(mode(&path)?, 0o600);
        std::fs::remove_file(&path)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn test_sqlite_storage_leaves_a_directory_alone() -> anyhow::Result<()> {
        let path = temp_path("a-directory");
        std::fs::create_dir(&path)?;
        let mode_before = mode(&path)?;
        let storage = SqliteQueryCacheStorage::new(&path)?;
        assert!(storage.load().is_err());
        assert!(storage.save(b"one").is_err());
        assert_eq!(mode(&path)?, mode_before);
        std::fs::remove_dir(&path)?;
        Ok(())
    }

    #[test]
    fn test_sqlite_storage_reads_a_file_that_could_not_be_opened_before() -> anyhow::Result<()> {
        let directory = temp_path("directory");
        let path = directory.join("query-cache.sqlite");
        SqliteQueryCacheStorage::new(&path)?.save(b"one")?;
        // Move the directory away, and put a file in its place so `load`
        // can't create another one.
        let moved = temp_path("moved-directory");
        std::fs::rename(&directory, &moved)?;
        std::fs::write(&directory, b"")?;

        let storage = SqliteQueryCacheStorage::new(&path)?;
        assert!(storage.load().is_err());
        std::fs::remove_file(&directory)?;
        std::fs::rename(&moved, &directory)?;
        assert_eq!(storage.load()?, Some(b"one".to_vec()));
        std::fs::remove_dir_all(&directory)?;
        Ok(())
    }

    #[test]
    fn test_sqlite_storage_deletes_a_file_it_cannot_read_only_to_save() -> anyhow::Result<()> {
        let path = temp_path("unreadable");
        // `load` fails because the table has no `snapshot` column.
        Connection::open(&path)?
            .execute("CREATE TABLE query_cache (id INTEGER PRIMARY KEY)", [])?;
        let file = std::fs::read(&path)?;
        let storage = SqliteQueryCacheStorage::new(&path)?;
        assert!(storage.load().is_err());
        assert_eq!(std::fs::read(&path)?, file);

        storage.save(b"one")?;
        drop(storage);
        assert_eq!(
            SqliteQueryCacheStorage::new(&path)?.load()?,
            Some(b"one".to_vec())
        );
        std::fs::remove_file(&path)?;
        Ok(())
    }

    #[test]
    fn test_sqlite_storage_replaces_a_damaged_file() -> anyhow::Result<()> {
        // SQLite finds damage to the header when it opens the file, and damage
        // to the second page, which holds the table, when it reads the
        // snapshot.
        for damaged in [0..100, 4096..8192] {
            let path = temp_path("damaged");
            SqliteQueryCacheStorage::new(&path)?.save(b"one")?;
            let mut file = std::fs::read(&path)?;
            file[damaged].fill(0xff);
            std::fs::write(&path, file)?;

            let storage = SqliteQueryCacheStorage::new(&path)?;
            assert_eq!(storage.load()?, None);
            storage.save(b"two")?;
            drop(storage);
            assert_eq!(
                SqliteQueryCacheStorage::new(&path)?.load()?,
                Some(b"two".to_vec())
            );
            std::fs::remove_file(&path)?;
        }
        Ok(())
    }

    #[test]
    fn test_sqlite_storage_replaces_a_file_whose_damage_only_a_save_finds() -> anyhow::Result<()> {
        for replacement in [&b"{}"[..], "bob's message ".repeat(2000).as_bytes()] {
            let path = temp_path("damaged-free-page");
            let storage = SqliteQueryCacheStorage::new(&path)?;
            // The snapshot shrinks, which leaves pages on the database's
            // list of free pages.
            storage.save("alice's older message ".repeat(10_000).as_bytes())?;
            storage.save("alice's message ".repeat(500).as_bytes())?;
            drop(storage);
            // Bytes 32 to 36 of the header hold the number of the first free
            // page, counting from 1. `load` doesn't read that page, but a
            // save that needs a new page does.
            let mut file = std::fs::read(&path)?;
            let free_page = u32::from_be_bytes(file[32..36].try_into()?) as usize;
            assert!(free_page > 1, "no free pages");
            file[(free_page - 1) * 4096..free_page * 4096].fill(0xff);
            std::fs::write(&path, file)?;

            // Alice signs out in the next run.
            let storage = SqliteQueryCacheStorage::new(&path)?;
            assert!(storage.load()?.is_some());
            storage.save(replacement)?;
            drop(storage);
            assert_eq!(
                SqliteQueryCacheStorage::new(&path)?.load()?,
                Some(replacement.to_vec())
            );
            std::fs::remove_file(&path)?;
        }
        Ok(())
    }
}
