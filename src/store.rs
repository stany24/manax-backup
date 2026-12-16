//! The copy on disk and its index:
//!
//! - `files/data/…` the main server's data folder, `files/{id}/…` its save points, both plain mirrors;
//! - `snapshots/` the database snapshots;
//! - `partial/{sha256}` the sends that did not end;
//! - `backup.db` the size, date and hash of each file held, so that the inventory reads none.
//!
//! The index is written after the file: a stop in between leaves it behind, and the main server sends again.
//! Every call blocks: run it on the blocking pool.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use diesel::prelude::*;
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
use manax_library::backup::{FileNameDto, HeldFileDto, InventoryDto, SnapshotDto};
use manax_library::chrono::{DateTime, SecondsFormat, Utc};
use manax_library::dto::date;
use sha2::{Digest, Sha256};

use crate::identity::hex;

const MIGRATIONS: EmbeddedMigrations = embed_migrations!();
/// `save_point` of the data folder in the index.
const DATA: i64 = -1;

diesel::table! {
    files (save_point, path) {
        save_point -> BigInt,
        path -> Text,
        size -> BigInt,
        modified -> Text,
        sha256 -> Text,
    }
}

diesel::table! {
    snapshots (taken) {
        taken -> Text,
        size -> BigInt,
        sha256 -> Text,
    }
}

diesel::table! {
    retention (id) {
        id -> Integer,
        days -> BigInt,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Database(#[from] diesel::result::Error),
    #[error("the index holds a date that cannot be read")]
    Date(#[from] manax_library::chrono::ParseError),
}

pub struct Store {
    folder: PathBuf,
    /// Also held while a file and its row change together.
    index: Mutex<SqliteConnection>,
    sending: Mutex<HashSet<String>>,
}

/// The only send of its hash, until dropped.
pub struct Sending {
    store: Arc<Store>,
    sha256: String,
}

impl Drop for Sending {
    fn drop(&mut self) {
        lock(&self.store.sending).remove(&self.sha256);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether the name stays inside the storage folder. Refuses more than the library's check: a part that this system
/// reads as several (a backslash on Windows), and a save point that cannot be one.
pub fn is_allowed(name: &FileNameDto) -> bool {
    name.is_contained()
        && name.save_point.is_none_or(|id| id >= 0)
        && name.path.split('/').all(|part| {
            let mut components = Path::new(part).components();
            matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none()
        })
}

fn timestamp(date: DateTime<Utc>) -> String {
    date.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

impl Store {
    pub fn open(folder: &Path) -> io::Result<Self> {
        for name in ["files", "snapshots", "partial"] {
            fs::create_dir_all(folder.join(name))?;
        }
        let database = folder.join("backup.db");
        let url = database
            .to_str()
            .ok_or_else(|| io::Error::other("the storage folder is not UTF-8"))?;
        let mut index = SqliteConnection::establish(url).map_err(io::Error::other)?;
        index.run_pending_migrations(MIGRATIONS).map_err(io::Error::other)?;
        Ok(Self {
            folder: folder.to_owned(),
            index: Mutex::new(index),
            sending: Mutex::default(),
        })
    }

    /// None while another send of the same content runs.
    pub fn claim(self: &Arc<Self>, sha256: &str) -> Option<Sending> {
        lock(&self.sending).insert(sha256.to_owned()).then(|| Sending {
            store: self.clone(),
            sha256: sha256.to_owned(),
        })
    }

    /// Where the bytes of an unfinished send are. `sha256` must have been checked.
    pub fn partial(&self, sha256: &str) -> PathBuf {
        self.folder.join("partial").join(sha256)
    }

    pub fn received(&self, sha256: &str) -> io::Result<u64> {
        match fs::metadata(self.partial(sha256)) {
            Ok(metadata) => Ok(metadata.len()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error),
        }
    }

    /// Whether the unfinished send holds the content its name announces.
    pub fn verify(&self, sha256: &str) -> io::Result<bool> {
        let mut file = File::open(self.partial(sha256))?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0; 1 << 16];
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                return Ok(hex(&hasher.finalize()) == sha256);
            }
            hasher.update(&buffer[..read]);
        }
    }

    fn area(&self, save_point: Option<i64>) -> PathBuf {
        let area = save_point.map_or_else(|| "data".to_owned(), |id| id.to_string());
        self.folder.join("files").join(area)
    }

    /// `name` must have passed [`is_allowed`].
    fn file_path(&self, name: &FileNameDto) -> PathBuf {
        let mut path = self.area(name.save_point);
        path.extend(name.path.split('/'));
        path
    }

    fn snapshot_file(&self, taken: DateTime<Utc>) -> PathBuf {
        let name = taken.format("%Y%m%dT%H%M%S%.9fZ.db").to_string();
        self.folder.join("snapshots").join(name)
    }

    /// Moves a verified send to its place. `file.name` must have passed [`is_allowed`].
    pub fn keep_file(&self, file: &HeldFileDto) -> Result<(), StoreError> {
        let mut index = lock(&self.index);
        move_into(&self.partial(&file.sha256), &self.file_path(&file.name))?;
        diesel::replace_into(files::table)
            .values((
                files::save_point.eq(file.name.save_point.unwrap_or(DATA)),
                files::path.eq(&file.name.path),
                files::size.eq(file.size as i64),
                files::modified.eq(timestamp(file.modified)),
                files::sha256.eq(&file.sha256),
            ))
            .execute(&mut *index)?;
        Ok(())
    }

    pub fn keep_snapshot(&self, snapshot: &SnapshotDto) -> Result<(), StoreError> {
        let mut index = lock(&self.index);
        move_into(&self.partial(&snapshot.sha256), &self.snapshot_file(snapshot.taken))?;
        diesel::replace_into(snapshots::table)
            .values((
                snapshots::taken.eq(timestamp(snapshot.taken)),
                snapshots::size.eq(snapshot.size as i64),
                snapshots::sha256.eq(&snapshot.sha256),
            ))
            .execute(&mut *index)?;
        Ok(())
    }

    /// The file on disk of a name that is held.
    pub fn held_file(&self, name: &FileNameDto) -> Result<Option<PathBuf>, StoreError> {
        let held: i64 = files::table
            .find((name.save_point.unwrap_or(DATA), &name.path))
            .count()
            .get_result(&mut *lock(&self.index))?;
        Ok((held > 0).then(|| self.file_path(name)))
    }

    pub fn held_snapshot(&self, taken: DateTime<Utc>) -> Result<Option<PathBuf>, StoreError> {
        let held: i64 = snapshots::table
            .find(timestamp(taken))
            .count()
            .get_result(&mut *lock(&self.index))?;
        Ok((held > 0).then(|| self.snapshot_file(taken)))
    }

    /// Deletes a file, and the folders it leaves empty. Nothing to do when it is not held.
    pub fn remove(&self, name: &FileNameDto) -> Result<(), StoreError> {
        let mut index = lock(&self.index);
        let row = files::table.find((name.save_point.unwrap_or(DATA), &name.path));
        if diesel::delete(row).execute(&mut *index)? == 0 {
            return Ok(());
        }
        let path = self.file_path(name);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let area = self.area(name.save_point);
        for folder in path.ancestors().skip(1).take_while(|folder| *folder != area) {
            // Fails on the first that is not empty.
            if fs::remove_dir(folder).is_err() {
                break;
            }
        }
        Ok(())
    }

    pub fn inventory(&self) -> Result<InventoryDto, StoreError> {
        let mut index = lock(&self.index);
        let files = files::table
            .order((files::save_point, files::path))
            .load::<(i64, String, i64, String, String)>(&mut *index)?
            .into_iter()
            .map(|(save_point, path, size, modified, sha256)| {
                Ok(HeldFileDto {
                    name: FileNameDto {
                        save_point: (save_point != DATA).then_some(save_point),
                        path,
                    },
                    size: size as u64,
                    modified: date::parse(&modified)?,
                    sha256,
                })
            })
            .collect::<Result<_, StoreError>>()?;
        let snapshots = snapshots::table
            .order(snapshots::taken.desc())
            .load::<(String, i64, String)>(&mut *index)?
            .into_iter()
            .map(|(taken, size, sha256)| {
                Ok(SnapshotDto {
                    taken: date::parse(&taken)?,
                    size: size as u64,
                    sha256,
                })
            })
            .collect::<Result<_, StoreError>>()?;
        Ok(InventoryDto { files, snapshots })
    }

    pub fn set_retention(&self, days: u32) -> Result<(), StoreError> {
        diesel::replace_into(retention::table)
            .values((retention::id.eq(1), retention::days.eq(i64::from(days))))
            .execute(&mut *lock(&self.index))?;
        Ok(())
    }

    /// As the main server last gave it.
    pub fn retention(&self) -> Result<Option<u32>, StoreError> {
        let days: Option<i64> = retention::table
            .select(retention::days)
            .first(&mut *lock(&self.index))
            .optional()?;
        Ok(days.and_then(|days| days.try_into().ok()))
    }
}

/// Renames `from` over `to`, both in the storage folder, and makes the rename durable.
fn move_into(from: &Path, to: &Path) -> io::Result<()> {
    let folder = to.parent().ok_or_else(|| io::Error::other("a file without a folder"))?;
    fs::create_dir_all(folder)?;
    File::open(from)?.sync_all()?;
    fs::rename(from, to)?;
    #[cfg(unix)]
    File::open(folder)?.sync_all()?;
    Ok(())
}
