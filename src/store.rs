//! The copy on disk and its index:
//!
//! - `files/data/…` the main server's data folder, `files/{id}/…` its save points, both plain mirrors;
//! - `deleted/{when}/…` what was deleted or replaced, laid out as in `files/`, one file to each `{when}`;
//! - `snapshots/{taken}.db` the database snapshots;
//! - `partial/{sha256}` the sends that did not end;
//! - `backup.db` the size, date and hash of each file held, so that the inventory reads none.
//!
//! The index is written after the file: a stop in between leaves it behind, and the main server sends again.
//! Every call blocks: run it on the blocking pool.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use diesel::prelude::*;
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
use manax_library::backup::client::hex;
use manax_library::backup::{FileNameDto, HeldFileDto, InventoryDto, RestoreFileDto, SnapshotDto};
use manax_library::chrono::{DateTime, NaiveDateTime, SecondsFormat, TimeDelta, Utc};
use manax_library::dto::date;
use sha2::{Digest, Sha256};

const MIGRATIONS: EmbeddedMigrations = embed_migrations!();
/// `save_point` of the data folder in the index.
const DATA: i64 = -1;
/// Until the main server gives its own.
const DEFAULT_RETENTION_DAYS: u32 = 30;
/// How long every snapshot is kept, before one to a day is.
const ALL_SNAPSHOTS: TimeDelta = TimeDelta::hours(24);
/// How far the clocks of the two servers may be apart. A deleted file taken for one too many harms nothing.
const CLOCK_SKEW: TimeDelta = TimeDelta::hours(1);
/// How a date names what is in `deleted` and `snapshots`.
const STAMP: &str = "%Y%m%dT%H%M%S%.9fZ";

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

pub type Clock = Box<dyn Fn() -> DateTime<Utc> + Send + Sync>;

pub struct Store {
    folder: PathBuf,
    clock: Clock,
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
        Self::open_with_clock(folder, Box::new(|| SystemTime::now().into()))
    }

    /// [`Store::open`] with the time that dates and purges what is deleted.
    pub fn open_with_clock(folder: &Path, clock: Clock) -> io::Result<Self> {
        for name in ["files", "deleted", "snapshots", "partial"] {
            fs::create_dir_all(folder.join(name))?;
        }
        let database = folder.join("backup.db");
        let url = database
            .to_str()
            .ok_or_else(|| io::Error::other("the storage folder is not UTF-8"))?;
        let mut index = SqliteConnection::establish(url).map_err(io::Error::other)?;
        // An export reads the index of a running server.
        diesel::sql_query("PRAGMA busy_timeout = 30000")
            .execute(&mut index)
            .map_err(io::Error::other)?;
        index.run_pending_migrations(MIGRATIONS).map_err(io::Error::other)?;
        Ok(Self {
            folder: folder.to_owned(),
            clock,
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
        Ok(hash_file(&self.partial(sha256))? == sha256)
    }

    fn area(&self, save_point: Option<i64>) -> PathBuf {
        self.folder.join("files").join(area_name(save_point))
    }

    /// `name` must have passed [`is_allowed`].
    fn file_path(&self, name: &FileNameDto) -> PathBuf {
        let mut path = self.area(name.save_point);
        path.extend(name.path.split('/'));
        path
    }

    fn snapshot_file(&self, taken: DateTime<Utc>) -> PathBuf {
        let name = format!("{}.db", taken.format(STAMP));
        self.folder.join("snapshots").join(name)
    }

    /// Moves a verified send to its place, and what it replaces to `deleted`. `file.name` must have passed
    /// [`is_allowed`].
    pub fn keep_file(&self, file: &HeldFileDto) -> Result<(), StoreError> {
        let mut index = lock(&self.index);
        let partial = self.partial(&file.sha256);
        // The date stays with the file once it is out of the index.
        File::options()
            .write(true)
            .open(&partial)?
            .set_modified(SystemTime::from(file.modified))?;
        let row = files::table.find((file.name.save_point.unwrap_or(DATA), &file.name.path));
        let held: Option<String> = row.select(files::sha256).first(&mut *index).optional()?;
        let path = self.file_path(&file.name);
        if held.as_ref() != Some(&file.sha256) && path.is_file() {
            // Out of the index first: a stop before the new file is in place makes the main server send again.
            diesel::delete(row).execute(&mut *index)?;
            self.set_aside(&file.name)?;
        }
        move_into(&partial, &path)?;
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

    /// The files as they were at `taken`, for a restore of the snapshot of that date: of each name, one version among the
    /// one held and those deleted or replaced since (see [`version_at`]).
    pub fn files_at(&self, taken: DateTime<Utc>) -> Result<Vec<RestoreFileDto>, StoreError> {
        let mut versions: BTreeMap<(Option<i64>, String), Vec<RestoreFileDto>> = BTreeMap::new();
        {
            // Nothing moves while both are listed.
            let held = self.inventory_of(&mut lock(&self.index))?.files;
            let mut deleted = self.deleted_since(taken - CLOCK_SKEW)?;
            deleted.sort_by_key(|file| file.deleted);
            let held = held.into_iter().map(|file| RestoreFileDto { file, deleted: None });
            for version in deleted.into_iter().chain(held) {
                let name = (version.file.name.save_point, version.file.name.path.clone());
                versions.entry(name).or_default().push(version);
            }
        }
        let mut chosen: BTreeMap<_, _> = versions
            .into_iter()
            .map(|(name, versions)| (name, version_at(versions, taken)))
            .collect();
        drop_clashes(&mut chosen, taken);
        chosen
            .into_values()
            .map(|mut chosen| {
                // The index keeps no hash of what is deleted: only what is chosen is read.
                if let Some(when) = chosen.deleted {
                    chosen.file.sha256 = hash_file(&self.deleted_path(&chosen.file.name, when))?;
                }
                Ok(chosen)
            })
            .collect()
    }

    /// What was deleted or replaced after `since`, the hashes left empty.
    fn deleted_since(&self, since: DateTime<Utc>) -> io::Result<Vec<RestoreFileDto>> {
        let mut found = Vec::new();
        for entry in fs::read_dir(self.folder.join("deleted"))? {
            let entry = entry?;
            let when = entry.file_name();
            let when = when
                .to_str()
                .and_then(|name| NaiveDateTime::parse_from_str(name, STAMP).ok());
            let Some(when) = when.map(|when| when.and_utc()).filter(|when| *when > since) else {
                continue;
            };
            let mut folders = vec![entry.path()];
            while let Some(folder) = folders.pop() {
                for child in fs::read_dir(&folder)? {
                    let child = child?;
                    if child.file_type()?.is_dir() {
                        folders.push(child.path());
                        continue;
                    }
                    let path = child.path();
                    let Some(name) = path.strip_prefix(entry.path()).ok().and_then(file_name) else {
                        continue;
                    };
                    let metadata = child.metadata()?;
                    found.push(RestoreFileDto {
                        file: HeldFileDto {
                            name,
                            size: metadata.len(),
                            modified: metadata.modified()?.into(),
                            sha256: String::new(),
                        },
                        deleted: Some(when),
                    });
                }
            }
        }
        Ok(found)
    }

    /// `name` must have passed [`is_allowed`].
    fn deleted_path(&self, name: &FileNameDto, when: DateTime<Utc>) -> PathBuf {
        let mut path = self.folder.join("deleted").join(when.format(STAMP).to_string());
        path.push(area_name(name.save_point));
        path.extend(name.path.split('/'));
        path
    }

    /// The file on disk of what was deleted or replaced at `when`.
    pub fn deleted_file(&self, name: &FileNameDto, when: DateTime<Utc>) -> Option<PathBuf> {
        Some(self.deleted_path(name, when)).filter(|path| path.is_file())
    }

    /// Moves a file to `deleted`, and removes the folders it leaves empty. Nothing to do when it is not held.
    pub fn remove(&self, name: &FileNameDto) -> Result<(), StoreError> {
        let mut index = lock(&self.index);
        let row = files::table.find((name.save_point.unwrap_or(DATA), &name.path));
        if diesel::delete(row).execute(&mut *index)? == 0 {
            return Ok(());
        }
        if self.file_path(name).is_file() {
            self.set_aside(name)?;
        }
        let path = self.file_path(name);
        let area = self.area(name.save_point);
        for folder in path.ancestors().skip(1).take_while(|folder| *folder != area) {
            // Fails on the first that is not empty.
            if fs::remove_dir(folder).is_err() {
                break;
            }
        }
        Ok(())
    }

    /// Moves a file of the mirror to `deleted`, under a date of its own. The index must be locked.
    fn set_aside(&self, name: &FileNameDto) -> io::Result<()> {
        let deleted = self.folder.join("deleted");
        let mut when = (self.clock)();
        let mut folder = deleted.join(when.format(STAMP).to_string());
        while folder.exists() {
            when += TimeDelta::nanoseconds(1);
            folder = deleted.join(when.format(STAMP).to_string());
        }
        let mut to = folder.join(area_name(name.save_point));
        to.extend(name.path.split('/'));
        move_into(&self.file_path(name), &to)
    }

    /// Drops what the retention no longer keeps: deleted files older than it, and snapshots, of which all are kept for
    /// a day, then the last of each day. The newest snapshot is always kept.
    pub fn purge(&self) -> Result<(), StoreError> {
        let days = self.retention()?.unwrap_or(DEFAULT_RETENTION_DAYS);
        let mut index = lock(&self.index);
        let now = (self.clock)();
        let oldest = now.checked_sub_signed(TimeDelta::days(days.into()));
        let is_expired = |date: DateTime<Utc>| oldest.is_some_and(|oldest| date < oldest);

        for entry in fs::read_dir(self.folder.join("deleted"))? {
            let entry = entry?;
            let name = entry.file_name();
            let when = name
                .to_str()
                .and_then(|name| NaiveDateTime::parse_from_str(name, STAMP).ok());
            if when.is_some_and(|when| is_expired(when.and_utc())) {
                fs::remove_dir_all(entry.path())?;
            }
        }

        let newest_first: Vec<String> = snapshots::table
            .select(snapshots::taken)
            .order(snapshots::taken.desc())
            .load(&mut *index)?;
        let mut day = None;
        for (rank, row) in newest_first.iter().enumerate() {
            let taken = date::parse(row)?;
            let is_last_of_day = day.replace(taken.date_naive()) != Some(taken.date_naive());
            if rank == 0 || !is_expired(taken) && (is_last_of_day || now - taken <= ALL_SNAPSHOTS) {
                continue;
            }
            match fs::remove_file(self.snapshot_file(taken)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            diesel::delete(snapshots::table.find(row)).execute(&mut *index)?;
        }
        Ok(())
    }

    pub fn inventory(&self) -> Result<InventoryDto, StoreError> {
        self.inventory_of(&mut lock(&self.index))
    }

    fn inventory_of(&self, index: &mut SqliteConnection) -> Result<InventoryDto, StoreError> {
        let files = files::table
            .order((files::save_point, files::path))
            .load::<(i64, String, i64, String, String)>(index)?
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
            .load::<(String, i64, String)>(index)?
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

/// Of the versions of a name, oldest first, the one there was at `taken`. The oldest was still held then, but may have
/// been replaced on the main server just before, and here just after: a later one is taken when its date tells so, being
/// after that of the one it replaced and not after `taken`. A date that goes back (a file copied with its own) tells
/// nothing of when it was put there.
fn version_at(versions: Vec<RestoreFileDto>, taken: DateTime<Utc>) -> RestoreFileDto {
    versions
        .into_iter()
        .reduce(|chosen, next| {
            let is_later = next.file.modified > chosen.file.modified || !is_held_at(&chosen, taken);
            if next.file.modified <= taken && is_later {
                next
            } else {
                chosen
            }
        })
        .expect("a name has a version")
}

/// Whether the version was neither deleted nor replaced yet at `taken`, the clocks taken for equal.
fn is_held_at(version: &RestoreFileDto, taken: DateTime<Utc>) -> bool {
    version.deleted.is_none_or(|when| when > taken)
}

/// A name may be of a file at one time and of a folder at another, and only one of them can be restored: the likelier to
/// have been there at `taken`.
fn drop_clashes(chosen: &mut BTreeMap<(Option<i64>, String), RestoreFileDto>, taken: DateTime<Utc>) {
    // The higher, the likelier: of those dated before, the last; of those dated after, the first.
    let likelihood = |version: &RestoreFileDto| {
        let since = version.file.modified - taken;
        let is_before = since <= TimeDelta::zero();
        (
            is_before,
            is_held_at(version, taken),
            if is_before { since } else { -since },
        )
    };
    let mut dropped = HashSet::new();
    for ((save_point, path), inside) in &*chosen {
        for (end, _) in path.match_indices('/') {
            let name = (*save_point, path[..end].to_owned());
            if let Some(file) = chosen.get(&name) {
                dropped.insert(if likelihood(file) >= likelihood(inside) {
                    (*save_point, path.clone())
                } else {
                    name
                });
            }
        }
    }
    chosen.retain(|name, _| !dropped.contains(name));
}

fn area_name(save_point: Option<i64>) -> String {
    save_point.map_or_else(|| "data".to_owned(), |id| id.to_string())
}

/// The name of a path laid out as in `files/`, none for any other.
fn file_name(path: &Path) -> Option<FileNameDto> {
    let mut parts = path.iter().map(|part| part.to_str());
    let save_point = match parts.next()?? {
        "data" => None,
        id => Some(id.parse().ok()?),
    };
    let path = parts.collect::<Option<Vec<_>>>()?.join("/");
    Some(FileNameDto { save_point, path }).filter(is_allowed)
}

/// The SHA-256 of a file, as the protocol writes it.
pub fn hash_file(path: &Path) -> io::Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0; 1 << 16];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            return Ok(hex(&hasher.finalize()));
        }
        hasher.update(&buffer[..read]);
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
