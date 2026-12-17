//! Restore and export, against a backup server over TLS; the first test with the main server on both ends.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use diesel::prelude::*;
use manax_backup::client::{Client, ClientError};
use manax_backup::identity::{Identity, hex};
use manax_backup::restore::{Options, Report, RestoreError, Source, restore};
use manax_backup::store::Store;
use manax_backup::{routes, server};
use manax_library::backup::{FileNameDto, HeldFileDto, SnapshotDto};
use manax_library::chrono::{DateTime, TimeDelta, Utc};
use manax_library::dto::backup::BackupSettingsUpdateDto;
use manax_server::backup::sync::Syncer;
use manax_server::config::Config;
use manax_server::db::{Database, DbError};
use manax_server::features::Features;
use manax_server::settings::Settings;
use manax_server::{AppState, router};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

struct Backup {
    folder: TempDir,
    store: Arc<Store>,
    address: String,
    key: String,
    fingerprint: String,
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl Backup {
    async fn start() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let now = Arc::new(Mutex::new(Utc::now()));
        let clock = now.clone();
        let store = Arc::new(Store::open_with_clock(folder.path(), Box::new(move || *clock.lock().unwrap())).unwrap());
        let identity = Identity::load_or_generate(folder.path()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let app = routes::router(store.clone(), &identity.key);
        tokio::spawn(server::serve(listener, identity.tls, app, std::future::pending()));
        Self {
            folder,
            store,
            address,
            key: identity.key,
            fingerprint: identity.fingerprint,
            now,
        }
    }

    async fn remote(&self) -> Source {
        let client = Client::connect(&self.address, &self.key, &self.fingerprint)
            .await
            .unwrap();
        Source::Remote(Box::new(client))
    }

    fn keep(&self, save_point: Option<i64>, path: &str, content: &[u8], modified: DateTime<Utc>) {
        let sha256 = hex(&Sha256::digest(content));
        fs::write(self.store.partial(&sha256), content).unwrap();
        let file = HeldFileDto {
            name: FileNameDto {
                save_point,
                path: path.into(),
            },
            size: content.len() as u64,
            modified,
            sha256,
        };
        self.store.keep_file(&file).unwrap();
    }

    /// A database with the given save points, as taken at `taken`.
    fn keep_database(&self, taken: DateTime<Utc>, save_points: &[(i64, &str)]) {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("manax.db");
        let mut connection = SqliteConnection::establish(path.to_str().unwrap()).unwrap();
        diesel::sql_query("CREATE TABLE save_points (id INTEGER PRIMARY KEY, path TEXT NOT NULL UNIQUE)")
            .execute(&mut connection)
            .unwrap();
        for (id, path) in save_points {
            diesel::sql_query("INSERT INTO save_points VALUES (?, ?)")
                .bind::<diesel::sql_types::BigInt, _>(id)
                .bind::<diesel::sql_types::Text, _>(path)
                .execute(&mut connection)
                .unwrap();
        }
        drop(connection);
        let content = fs::read(path).unwrap();
        let sha256 = hex(&Sha256::digest(&content));
        fs::write(self.store.partial(&sha256), &content).unwrap();
        let snapshot = SnapshotDto {
            taken,
            size: content.len() as u64,
            sha256,
        };
        self.store.keep_snapshot(&snapshot).unwrap();
    }
}

fn options(data: &Path, maps: &[(&str, &Path)]) -> Options {
    Options {
        data: data.to_owned(),
        maps: maps.iter().map(|(old, new)| (old.into(), new.into())).collect(),
        at: None,
    }
}

fn save_points_of(data: &Path) -> Vec<String> {
    #[derive(QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        path: String,
    }
    let database = data.join("manax.db");
    let mut connection = SqliteConnection::establish(database.to_str().unwrap()).unwrap();
    diesel::sql_query("SELECT path FROM save_points ORDER BY id")
        .load::<Row>(&mut connection)
        .unwrap()
        .into_iter()
        .map(|row| row.path)
        .collect()
}

/// A main server on a data folder, and its address.
async fn main_server(data: &Path) -> (AppState, String) {
    let config = Config {
        data_dir: data.to_owned(),
        listen: "127.0.0.1:0".parse().unwrap(),
        trusted_proxies: Vec::new(),
        development: false,
    };
    let database = Database::open(&config.database_path()).unwrap();
    let settings = Settings::load(data).unwrap();
    let features = Features::load(data).unwrap();
    let state = AppState::new(database, config, settings, features);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = router(state.clone());
    let limits = manax_server::server::Limits::default();
    tokio::spawn(manax_server::server::serve(
        listener,
        app,
        limits,
        Vec::new(),
        std::future::pending(),
    ));
    (state, url)
}

async fn sign_in(url: &str, route: &str) -> String {
    let answer = reqwest::Client::new()
        .post(format!("{url}{route}"))
        .header("content-type", "application/json")
        .body(json!({"username": "owner", "password": "Correct-Horse-9"}).to_string())
        .send()
        .await
        .unwrap();
    assert!(answer.status().is_success(), "{}", answer.status());
    let answer: Value = serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
    answer["accessToken"].as_str().unwrap().to_owned()
}

async fn fetch(url: &str, route: &str, token: &str) -> Vec<u8> {
    let answer = reqwest::Client::new()
        .get(format!("{url}{route}"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert!(answer.status().is_success(), "{route}: {}", answer.status());
    answer.bytes().await.unwrap().to_vec()
}

#[tokio::test]
async fn the_main_server_starts_on_what_was_restored_elsewhere() {
    let backup = Backup::start().await;
    let old = tempfile::tempdir().unwrap();
    let (data, save) = (old.path().join("data"), old.path().join("save"));
    let (state, url) = main_server(&data).await;
    sign_in(&url, "/api/auth/claim").await;

    let stored = save.to_string_lossy().into_owned();
    state
        .db
        .run(move |connection| -> Result<(), DbError> {
            diesel::sql_query("INSERT INTO save_points (id, path, creation) VALUES (1, ?, '2026-12-16T10:00:00Z')")
                .bind::<diesel::sql_types::Text, _>(stored)
                .execute(connection)?;
            diesel::sql_query(
                "INSERT INTO series (id, save_point_id, title, status, creation, last_modification) \
                 VALUES (1, 1, 'Serie', 0, '2026-12-16T10:00:00Z', '2026-12-16T10:00:00Z')",
            )
            .execute(connection)?;
            diesel::sql_query(
                "INSERT INTO chapters (id, serie_id, number, number_of_pages, creation, last_modification) \
                 VALUES (1, 1, 1, 1, '2026-12-16T10:00:00Z', '2026-12-16T10:00:00Z')",
            )
            .execute(connection)?;
            Ok(())
        })
        .await
        .unwrap();
    fs::create_dir_all(save.join("1")).unwrap();
    fs::write(save.join("1/1.cbz"), b"a chapter").unwrap();
    fs::write(save.join("1/poster"), b"a poster").unwrap();
    let settings = BackupSettingsUpdateDto {
        address: backup.address.clone(),
        key: Some(backup.key.clone()),
        fingerprint: backup.fingerprint.clone(),
        retention_days: 30,
    };
    assert!(state.backup.set(settings).unwrap());
    Syncer::new(state.clone()).pass().await.unwrap();
    drop(old);

    let new = tempfile::tempdir().unwrap();
    let (data, moved) = (new.path().join("data"), new.path().join("moved"));
    let report = restore(
        backup.remote().await,
        &options(&data, &[(save.to_str().unwrap(), &moved)]),
    )
    .await
    .unwrap();
    // The chapter, the poster and the settings.
    assert_eq!(report.restored, 3);
    assert!(data.join("settings.json").exists());
    assert_eq!(report.save_points, [(save.to_str().unwrap().to_owned(), moved.clone())]);
    assert_eq!(save_points_of(&data), [moved.to_str().unwrap()]);
    assert!(!data.join("backup.json").exists());

    let (_, url) = main_server(&data).await;
    let token = sign_in(&url, "/api/auth/login").await;
    assert_eq!(fetch(&url, "/api/series/1/poster", &token).await, b"a poster");
    assert_eq!(fetch(&url, "/api/chapters/1/archive", &token).await, b"a chapter");
}

/// A backup whose save point 1 is at `/old`, with a snapshot taken before a chapter was replaced and another deleted,
/// and one after. Returns the date between.
async fn with_history() -> (Backup, DateTime<Utc>) {
    let backup = Backup::start().await;
    let then = Utc::now() - TimeDelta::days(3);
    backup.keep(Some(1), "1/1.cbz", b"first", then);
    backup.keep(Some(1), "1/2.cbz", b"second", then);
    backup.keep(None, "persons/4", b"face", then);
    backup.keep_database(then + TimeDelta::hours(1), &[(1, "/old")]);
    let later = then + TimeDelta::days(1);
    *backup.now.lock().unwrap() = later;
    backup.keep(Some(1), "1/1.cbz", b"replaced", later);
    let deleted = FileNameDto {
        save_point: Some(1),
        path: "1/2.cbz".into(),
    };
    backup.store.remove(&deleted).unwrap();
    // Far enough after for the clock skew not to bring the deleted chapter back.
    backup.keep_database(later + TimeDelta::hours(2), &[(1, "/old")]);
    (backup, then + TimeDelta::hours(2))
}

async fn restored(source: Source, at: Option<DateTime<Utc>>) -> (TempDir, Report) {
    let new = tempfile::tempdir().unwrap();
    let (data, save) = (new.path().join("data"), new.path().join("save"));
    let mut options = options(&data, &[("/old", &save)]);
    options.at = at;
    let report = restore(source, &options).await.unwrap();
    (new, report)
}

#[tokio::test]
async fn an_older_snapshot_comes_with_what_was_deleted_since() {
    let (backup, between) = with_history().await;

    let (newest, report) = restored(backup.remote().await, None).await;
    assert_eq!(fs::read(newest.path().join("save/1/1.cbz")).unwrap(), b"replaced");
    assert_eq!(report.skipped, 0);

    // Over the network, then as an export on the backup machine.
    let local = Source::Local(Arc::new(Store::open(backup.folder.path()).unwrap()));
    for source in [backup.remote().await, local] {
        let (older, report) = restored(source, Some(between)).await;
        assert!(report.taken <= between);
        assert_eq!(report.restored, 3);
        assert_eq!(fs::read(older.path().join("save/1/1.cbz")).unwrap(), b"first");
        assert_eq!(fs::read(older.path().join("save/1/2.cbz")).unwrap(), b"second");
        assert_eq!(fs::read(older.path().join("data/persons/4")).unwrap(), b"face");
    }
}

#[tokio::test]
async fn an_interrupted_restore_is_completed() {
    let (backup, _) = with_history().await;
    let new = tempfile::tempdir().unwrap();
    let (data, save) = (new.path().join("data"), new.path().join("save"));
    let options = options(&data, &[("/old", &save)]);

    // As a stop leaves it: one file in place, one half received.
    fs::create_dir_all(save.join("1")).unwrap();
    let sha256 = hex(&Sha256::digest(b"replaced"));
    fs::write(save.join(format!("1/.{sha256}.manax-restore")), b"repl").unwrap();
    fs::create_dir_all(data.join("persons")).unwrap();
    fs::write(data.join("persons/4"), b"face").unwrap();
    let held = backup.store.inventory().unwrap().files;
    let face = held.iter().find(|file| file.name.path == "persons/4").unwrap();
    set_modified(&data.join("persons/4"), face.modified.into());

    let report = restore(backup.remote().await, &options).await.unwrap();
    assert_eq!((report.restored, report.kept), (1, 1));
    assert_eq!(fs::read(save.join("1/1.cbz")).unwrap(), b"replaced");
    assert_eq!(fs::read_dir(save.join("1")).unwrap().count(), 1);
}

fn set_modified(path: &Path, modified: SystemTime) {
    let file = fs::File::options().write(true).open(path).unwrap();
    file.set_modified(modified).unwrap();
}

#[tokio::test]
async fn nothing_of_the_users_is_overwritten() {
    let (backup, _) = with_history().await;
    let new = tempfile::tempdir().unwrap();
    let (data, save) = (new.path().join("data"), new.path().join("save"));
    let options = options(&data, &[("/old", &save)]);

    fs::create_dir_all(save.join("1")).unwrap();
    fs::write(save.join("1/1.cbz"), b"mine").unwrap();
    let refused = restore(backup.remote().await, &options).await;
    let Err(RestoreError::Conflicts(paths)) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(paths, [save.join("1/1.cbz")]);
    assert_eq!(fs::read(save.join("1/1.cbz")).unwrap(), b"mine");
    assert!(!data.join("manax.db").exists());
    assert!(!data.join("persons/4").exists());

    fs::write(data.join("manax.db"), b"a database").unwrap();
    let refused = restore(backup.remote().await, &options).await;
    assert!(matches!(refused, Err(RestoreError::DatabaseExists(_))), "{refused:?}");
    assert_eq!(fs::read(data.join("manax.db")).unwrap(), b"a database");
}

#[tokio::test]
async fn what_cannot_be_restored_is_told() {
    let (backup, _) = with_history().await;
    let new = tempfile::tempdir().unwrap();
    let data = new.path().join("data");

    let unknown = options(&data, &[("/elsewhere", new.path())]);
    let refused = restore(backup.remote().await, &unknown).await;
    assert!(matches!(refused, Err(RestoreError::UnknownSavePoint(_))), "{refused:?}");
    let relative = options(&data, &[("/old", &PathBuf::from("save"))]);
    let refused = restore(backup.remote().await, &relative).await;
    assert!(matches!(refused, Err(RestoreError::Relative(_))), "{refused:?}");
    let mut before = options(&data, &[]);
    before.at = Some(Utc::now() - TimeDelta::days(30));
    let refused = restore(backup.remote().await, &before).await;
    assert!(matches!(refused, Err(RestoreError::NoSnapshot)), "{refused:?}");

    let wrong = Client::connect(&backup.address, &backup.key, &"0".repeat(64)).await;
    assert!(matches!(wrong, Err(ClientError::Fingerprint)));
    let mut wrong = Client::connect(&backup.address, "wrong", &backup.fingerprint)
        .await
        .unwrap();
    assert!(matches!(wrong.inventory().await, Err(ClientError::Key)));
}
