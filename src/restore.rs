//! Making a data folder and save points out of the copy, over the network (`restore`) or from the storage folder itself
//! (`export`). Of the main server's layout it knows the database's name and its `save_points` table.
//!
//! An interrupted run is run again: a file in place with its size and date is left, a file half received is completed,
//! and the database takes its name last, so that a data folder with one is a finished restore.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{self, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use diesel::prelude::*;
use manax_library::backup::{
    DATABASE, DELETED, DeletedFileNameDto, FILES, FileNameDto, HeldFileDto, RestoreFileDto, SnapshotDto,
    SnapshotNameDto, is_sha256,
};
use manax_library::chrono::{DateTime, Utc};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

use crate::client::{Client, ClientError};
use crate::store::{Store, StoreError, hash_file, is_allowed};

const DATABASE_FILE: &str = "manax.db";
/// The database until the restore ends.
const UNFINISHED_DATABASE: &str = "manax.db.restoring";

diesel::table! {
    save_points (id) {
        id -> BigInt,
        path -> Text,
    }
}

pub enum Source {
    Remote(Box<Client>),
    Local(Arc<Store>),
}

#[derive(Debug, Clone, Default)]
pub struct Options {
    pub data: PathBuf,
    /// Original path of a save point, and where it goes instead.
    pub maps: Vec<(PathBuf, PathBuf)>,
    /// The last snapshot taken by then is restored, the newest when none.
    pub at: Option<DateTime<Utc>>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    pub taken: DateTime<Utc>,
    pub restored: usize,
    /// Already in place, as after an interrupted run.
    pub kept: usize,
    /// Of save points that the snapshot does not have.
    pub skipped: usize,
    /// The original and the new path of each save point.
    pub save_points: Vec<(String, PathBuf)>,
}

#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    #[error("{} already holds a database", .0.display())]
    DatabaseExists(PathBuf),
    #[error("the backup holds no database of that date")]
    NoSnapshot,
    #[error("no save point is at {}", .0.display())]
    UnknownSavePoint(PathBuf),
    #[error("not an absolute path without `..`: {}", .0.display())]
    Relative(PathBuf),
    #[error("two save points cannot both go to {}", .0.display())]
    SamePath(PathBuf),
    #[error("files that differ from the backup are in the way, move them first:\n{}", list(.0))]
    Conflicts(Vec<PathBuf>),
    #[error("not enough room on the disk of {}: {needed} bytes needed, {free} free", .path.display())]
    Space { path: PathBuf, needed: u64, free: u64 },
    #[error("the backup server names what cannot be restored: {0:?}")]
    Name(String),
    #[error("{} did not arrive as the backup holds it", .0.display())]
    Content(PathBuf),
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("cannot read or write the restored database: {0}")]
    Database(#[from] diesel::result::Error),
    #[error("cannot open the restored database: {0}")]
    Open(#[from] diesel::ConnectionError),
}

fn list(paths: &[PathBuf]) -> String {
    let lines: Vec<String> = paths.iter().map(|path| path.display().to_string()).collect();
    lines.join("\n")
}

/// What a file is fetched by.
enum Wanted<'a> {
    Database(&'a SnapshotDto),
    File(&'a RestoreFileDto),
}

impl Source {
    async fn snapshots(&mut self) -> Result<Vec<SnapshotDto>, RestoreError> {
        Ok(match self {
            Self::Remote(client) => client.inventory().await?.snapshots,
            Self::Local(store) => store.inventory()?.snapshots,
        })
    }

    async fn files_at(&mut self, taken: DateTime<Utc>) -> Result<Vec<RestoreFileDto>, RestoreError> {
        Ok(match self {
            Self::Remote(client) => client.files_at(&SnapshotNameDto { taken }).await?,
            Self::Local(store) => store.files_at(taken)?,
        })
    }

    /// Appends to `into`, which holds `offset` bytes.
    async fn fetch(
        &mut self,
        wanted: &Wanted<'_>,
        offset: u64,
        into: &mut tokio::fs::File,
    ) -> Result<(), RestoreError> {
        match self {
            Self::Remote(client) => match wanted {
                Wanted::Database(snapshot) => {
                    let query = serde_json::to_value(SnapshotNameDto { taken: snapshot.taken });
                    client.download(DATABASE, query, offset, into).await?;
                }
                Wanted::File(RestoreFileDto { file, deleted: None }) => {
                    client
                        .download(FILES, serde_json::to_value(&file.name), offset, into)
                        .await?;
                }
                Wanted::File(RestoreFileDto {
                    file,
                    deleted: Some(when),
                }) => {
                    let query = DeletedFileNameDto {
                        save_point: file.name.save_point,
                        path: file.name.path.clone(),
                        deleted: *when,
                    };
                    client
                        .download(DELETED, serde_json::to_value(&query), offset, into)
                        .await?;
                }
            },
            Self::Local(store) => {
                let path = match wanted {
                    Wanted::Database(snapshot) => store.held_snapshot(snapshot.taken)?,
                    Wanted::File(RestoreFileDto { file, deleted: None }) => store.held_file(&file.name)?,
                    Wanted::File(RestoreFileDto {
                        file,
                        deleted: Some(when),
                    }) => store.deleted_file(&file.name, *when),
                };
                let path = path.ok_or(ClientError::NotHeld)?;
                let mut from = tokio::fs::File::open(path).await?;
                from.seek(SeekFrom::Start(offset)).await?;
                tokio::io::copy(&mut from, into).await?;
            }
        }
        Ok(())
    }

    /// Puts the content at `to`, by way of `partial`, which an interrupted run leaves to be completed.
    async fn receive(&mut self, wanted: Wanted<'_>, partial: &Path, to: &Path) -> Result<(), RestoreError> {
        let (size, sha256) = match wanted {
            Wanted::Database(snapshot) => (snapshot.size, &snapshot.sha256),
            Wanted::File(file) => (file.file.size, &file.file.sha256),
        };
        let mut file = tokio::fs::File::options()
            .create(true)
            .append(true)
            .open(partial)
            .await?;
        let mut offset = file.metadata().await?.len();
        if offset > size {
            file.set_len(0).await?;
            offset = 0;
        }
        if offset < size {
            let fetched = self.fetch(&wanted, offset, &mut file).await;
            // What arrived is kept for the next run.
            file.flush().await?;
            fetched?;
        }
        file.sync_all().await?;
        drop(file);
        if hash_file(partial)? != *sha256 {
            fs::remove_file(partial)?;
            return Err(RestoreError::Content(to.to_owned()));
        }
        if let Wanted::File(file) = wanted {
            let modified = SystemTime::from(file.file.modified);
            fs::File::options().write(true).open(partial)?.set_modified(modified)?;
        }
        fs::rename(partial, to)?;
        Ok(())
    }
}

/// Beside the file it becomes, named by its content so that another content never completes it.
fn partial_of(to: &Path, sha256: &str) -> PathBuf {
    to.with_file_name(format!(".{sha256}.manax-restore"))
}

/// Whether the file in place is the one of the backup, by size and modified date like the main server's own compare.
/// None when there is nothing in place.
fn in_place(path: &Path, file: &HeldFileDto) -> io::Result<Option<bool>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            let modified: DateTime<Utc> = metadata.modified()?.into();
            // Not every file system keeps nanoseconds.
            let same_date = (modified - file.modified).num_seconds().abs() < 2;
            Ok(Some(metadata.is_file() && metadata.len() == file.size && same_date))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Where each save point of the database goes, by id, with its original path.
fn save_point_paths(database: &Path, options: &Options) -> Result<HashMap<i64, (String, PathBuf)>, RestoreError> {
    let mut connection = open(database)?;
    let stored: Vec<(i64, String)> = save_points::table
        .select((save_points::id, save_points::path))
        .load(&mut connection)?;
    let mut maps = options.maps.clone();
    let mut paths = HashMap::new();
    let mut taken = HashSet::new();
    for (id, original) in stored {
        let mapped = maps.iter().position(|(from, _)| from == Path::new(&original));
        let path: PathBuf = match mapped {
            Some(index) => maps.swap_remove(index).1,
            None => PathBuf::from(&original),
        };
        if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
            return Err(RestoreError::Relative(path));
        }
        // Without a trailing separator or `.`, as the main server stores them.
        let path: PathBuf = path.components().collect();
        if !taken.insert(path.clone()) {
            return Err(RestoreError::SamePath(path));
        }
        paths.insert(id, (original, path));
    }
    match maps.into_iter().next() {
        Some((from, _)) => Err(RestoreError::UnknownSavePoint(from)),
        None => Ok(paths),
    }
}

fn open(database: &Path) -> Result<SqliteConnection, RestoreError> {
    let url = database
        .to_str()
        .ok_or_else(|| io::Error::other("the data folder is not UTF-8"))?;
    Ok(SqliteConnection::establish(url)?)
}

fn write_paths(database: &Path, paths: &HashMap<i64, (String, PathBuf)>) -> Result<(), RestoreError> {
    let mut connection = open(database)?;
    connection.transaction(|connection| {
        // Paths are unique: two that trade places must first both leave.
        for id in paths.keys() {
            diesel::update(save_points::table.find(id))
                .set(save_points::path.eq(format!("restoring-{id}")))
                .execute(connection)?;
        }
        for (id, (_, path)) in paths {
            diesel::update(save_points::table.find(id))
                .set(save_points::path.eq(path.to_string_lossy().into_owned()))
                .execute(connection)?;
        }
        Ok::<_, diesel::result::Error>(())
    })?;
    Ok(())
}

/// Whether each disk has room for what goes on it: `(where, bytes)`.
#[cfg(unix)]
fn check_space(needs: &[(&Path, u64)]) -> Result<(), RestoreError> {
    use std::os::unix::fs::MetadataExt;

    let mut disks: HashMap<u64, (&Path, u64)> = HashMap::new();
    for (path, bytes) in needs {
        // The folder itself may not be made yet.
        let Some(existing) = path.ancestors().find(|folder| folder.exists()) else {
            continue;
        };
        let disk = disks.entry(fs::metadata(existing)?.dev()).or_insert((existing, 0));
        disk.1 += bytes;
    }
    for (path, needed) in disks.into_values() {
        let stat = rustix::fs::statvfs(path).map_err(io::Error::from)?;
        let free = stat.f_bavail.saturating_mul(stat.f_frsize);
        if needed > free {
            return Err(RestoreError::Space {
                path: path.to_owned(),
                needed,
                free,
            });
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_space(_needs: &[(&Path, u64)]) -> Result<(), RestoreError> {
    Ok(())
}

fn length(path: &Path) -> u64 {
    fs::metadata(path).map_or(0, |metadata| metadata.len())
}

pub async fn restore(mut source: Source, options: &Options) -> Result<Report, RestoreError> {
    let data = &options.data;
    // A log left without its database would be applied to the restored one.
    for name in ["", "-wal", "-journal"] {
        if data.join(format!("{DATABASE_FILE}{name}")).exists() {
            return Err(RestoreError::DatabaseExists(data.clone()));
        }
    }
    let snapshot = source
        .snapshots()
        .await?
        .into_iter()
        .filter(|snapshot| options.at.is_none_or(|at| snapshot.taken <= at))
        .max_by_key(|snapshot| snapshot.taken)
        .ok_or(RestoreError::NoSnapshot)?;
    if !is_sha256(&snapshot.sha256) {
        return Err(RestoreError::Name(snapshot.sha256));
    }

    fs::create_dir_all(data)?;
    let database = data.join(UNFINISHED_DATABASE);
    if !database.exists() || hash_file(&database)? != snapshot.sha256 {
        let partial = partial_of(&database, &snapshot.sha256);
        check_space(&[(data, snapshot.size.saturating_sub(length(&partial)))])?;
        source.receive(Wanted::Database(&snapshot), &partial, &database).await?;
    }
    let paths = save_point_paths(&database, options)?;

    let files = source.files_at(snapshot.taken).await?;
    let mut wanted = Vec::new();
    let mut conflicts = Vec::new();
    let (mut kept, mut skipped) = (0, 0);
    for file in &files {
        let name = &file.file.name;
        // It comes from the network, and becomes a path.
        if !is_allowed(name) || !is_sha256(&file.file.sha256) || is_database(name) {
            return Err(RestoreError::Name(name.path.clone()));
        }
        let folder = match name.save_point {
            None => data,
            Some(id) => match paths.get(&id) {
                Some((_, path)) => path,
                None => {
                    skipped += 1;
                    continue;
                }
            },
        };
        let mut to = folder.clone();
        to.extend(name.path.split('/'));
        match in_place(&to, &file.file)? {
            Some(true) => kept += 1,
            Some(false) => conflicts.push(to),
            None => wanted.push((file, to)),
        }
    }
    if !conflicts.is_empty() {
        return Err(RestoreError::Conflicts(conflicts));
    }
    let needs: Vec<(&Path, u64)> = wanted
        .iter()
        .map(|(file, to)| {
            let partial = partial_of(to, &file.file.sha256);
            (to.as_path(), file.file.size.saturating_sub(length(&partial)))
        })
        .collect();
    check_space(&needs)?;

    for (_, path) in paths.values() {
        fs::create_dir_all(path)?;
    }
    let restored = wanted.len();
    for (file, to) in wanted {
        if let Some(folder) = to.parent() {
            fs::create_dir_all(folder)?;
        }
        let partial = partial_of(&to, &file.file.sha256);
        source.receive(Wanted::File(file), &partial, &to).await?;
    }

    write_paths(&database, &paths)?;
    fs::File::open(&database)?.sync_all()?;
    fs::rename(&database, data.join(DATABASE_FILE))?;
    let mut save_points: Vec<(String, PathBuf)> = paths.into_values().collect();
    save_points.sort();
    Ok(Report {
        taken: snapshot.taken,
        restored,
        kept,
        skipped,
        save_points,
    })
}

/// Whether a file of the data folder would be taken for the database's.
fn is_database(name: &FileNameDto) -> bool {
    name.save_point.is_none() && name.path.starts_with(DATABASE_FILE)
}
