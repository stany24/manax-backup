//! Restore and export, against a backup server over TLS; the first test with the main server on both ends.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;
use diesel::prelude::*;
use manax_backup::client::{Client, ClientError};
use manax_backup::identity::Identity;
use manax_backup::restore::{Options, Report, RestoreError, Source, restore};
use manax_backup::store::Store;
use manax_backup::{routes, server};
use manax_library::backup::client::hex;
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
        self.keep_changed(save_point, path, content, modified, None);
    }

    fn keep_changed(
        &self,
        save_point: Option<i64>,
        path: &str,
        content: &[u8],
        modified: DateTime<Utc>,
        changed: Option<DateTime<Utc>>,
    ) {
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
        self.store.keep_file(&file, changed).unwrap();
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
    let limits = Settings::load(data).unwrap();
    let state = AppState::new(database, config, settings, limits, features);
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
    // The chapter, the poster, the settings and the limits.
    assert_eq!(report.restored, 4);
    assert!(data.join("settings.json").exists());
    assert!(data.join("limits.json").exists());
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
    assert!(matches!(wrong.inventory().await, Err(ClientError::WrongKey)));
}

/// A backup server that answers what it likes, and a client of it.
async fn lying(app: Router) -> (TempDir, Source) {
    let folder = tempfile::tempdir().unwrap();
    let identity = Identity::load_or_generate(folder.path()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(server::serve(listener, identity.tls, app, std::future::pending()));
    let client = Client::connect(&address, &identity.key, &identity.fingerprint)
        .await
        .unwrap();
    (folder, Source::Remote(Box::new(client)))
}

#[tokio::test]
async fn a_name_from_the_server_that_would_escape_is_refused() {
    // A database without save points, then a list naming one file.
    let honest = Backup::start().await;
    honest.keep_database(Utc::now(), &[]);
    let snapshot = honest.store.inventory().unwrap().snapshots.remove(0);
    let database = fs::read_dir(honest.folder.path().join("snapshots"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let database = fs::read(database.path()).unwrap();

    for (path, sha256) in [
        ("../escaped", "0".repeat(64)),
        ("/tmp/escaped", "0".repeat(64)),
        ("manax.db-wal", "0".repeat(64)),
        ("a", "../../escaped".to_owned()),
    ] {
        let inventory = json!({"files": [], "snapshots": [snapshot]});
        let file = json!([{"savePoint": null, "path": path, "size": 1,
            "modified": "2026-12-16T10:00:00Z", "sha256": sha256, "deleted": null}]);
        let database = database.clone();
        let app = Router::new()
            .route("/inventory", get(async move || inventory.to_string()))
            .route("/database", get(async move || database))
            .route("/restore", get(async move || file.to_string()));
        let (_folder, source) = lying(app).await;
        let new = tempfile::tempdir().unwrap();
        let data = new.path().join("data");
        let refused = restore(source, &options(&data, &[])).await;
        assert!(matches!(refused, Err(RestoreError::Name(_))), "{path}: {refused:?}");
        assert_eq!(fs::read_dir(new.path()).unwrap().count(), 1, "{path}");
        assert!(!data.join("manax.db").exists(), "{path}");
    }
}

#[tokio::test]
async fn what_the_server_answers_amiss_is_told() {
    for (status, expected) in [
        (StatusCode::UPGRADE_REQUIRED, "speaks another protocol version"),
        (StatusCode::NOT_FOUND, "does not hold what is asked"),
        (StatusCode::INTERNAL_SERVER_ERROR, "answered 500"),
        (StatusCode::OK, "unreadable answer"),
    ] {
        let app = Router::new().route("/inventory", get(async move || (status, "not json")));
        let (_folder, source) = lying(app).await;
        let new = tempfile::tempdir().unwrap();
        let error = restore(source, &options(new.path(), &[])).await.unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[tokio::test]
async fn content_damaged_in_the_copy_is_not_restored() {
    let (backup, _) = with_history().await;
    let held = backup.folder.path().join("files/data/persons/4");
    fs::write(&held, b"fa??").unwrap();
    let new = tempfile::tempdir().unwrap();
    let (data, save) = (new.path().join("data"), new.path().join("save"));
    let options = options(&data, &[("/old", &save)]);

    let refused = restore(backup.remote().await, &options).await;
    assert!(matches!(refused, Err(RestoreError::Content(_))), "{refused:?}");
    assert!(!data.join("manax.db").exists());
    assert_eq!(fs::read_dir(data.join("persons")).unwrap().count(), 0);

    // Repaired, the same run completes.
    fs::write(&held, b"face").unwrap();
    restore(backup.remote().await, &options).await.unwrap();
    assert_eq!(fs::read(data.join("persons/4")).unwrap(), b"face");
    assert!(data.join("manax.db").exists());
}

#[tokio::test]
async fn a_partial_longer_than_its_file_is_started_over() {
    let (backup, _) = with_history().await;
    let new = tempfile::tempdir().unwrap();
    let (data, save) = (new.path().join("data"), new.path().join("save"));
    fs::create_dir_all(save.join("1")).unwrap();
    let sha256 = hex(&Sha256::digest(b"replaced"));
    fs::write(
        save.join(format!("1/.{sha256}.manax-restore")),
        b"far too long to be it",
    )
    .unwrap();
    restore(backup.remote().await, &options(&data, &[("/old", &save)]))
        .await
        .unwrap();
    assert_eq!(fs::read(save.join("1/1.cbz")).unwrap(), b"replaced");
}

#[tokio::test]
async fn a_log_without_its_database_is_refused() {
    let (backup, _) = with_history().await;
    for name in ["manax.db-wal", "manax.db-journal"] {
        let new = tempfile::tempdir().unwrap();
        fs::write(new.path().join(name), b"a log").unwrap();
        let refused = restore(backup.remote().await, &options(new.path(), &[])).await;
        assert!(matches!(refused, Err(RestoreError::DatabaseExists(_))), "{refused:?}");
    }
}

#[tokio::test]
async fn save_points_can_trade_places_but_not_share_one() {
    let backup = Backup::start().await;
    let new = tempfile::tempdir().unwrap();
    let (data, a, b) = (new.path().join("data"), new.path().join("a"), new.path().join("b"));
    backup.keep(Some(1), "one", b"1", Utc::now() - TimeDelta::days(1));
    backup.keep(Some(2), "two", b"2", Utc::now() - TimeDelta::days(1));
    // A save point the database does not have.
    backup.keep(Some(3), "three", b"3", Utc::now() - TimeDelta::days(1));
    backup.keep_database(Utc::now(), &[(1, a.to_str().unwrap()), (2, b.to_str().unwrap())]);

    let shared = options(&data, &[(a.to_str().unwrap(), &b)]);
    let refused = restore(backup.remote().await, &shared).await;
    assert!(matches!(refused, Err(RestoreError::SamePath(_))), "{refused:?}");

    let traded = options(&data, &[(a.to_str().unwrap(), &b), (b.to_str().unwrap(), &a)]);
    let report = restore(backup.remote().await, &traded).await.unwrap();
    assert_eq!((report.restored, report.skipped), (2, 1));
    assert_eq!(save_points_of(&data), [b.to_str().unwrap(), a.to_str().unwrap()]);
    assert_eq!(fs::read(b.join("one")).unwrap(), b"1");
    assert_eq!(fs::read(a.join("two")).unwrap(), b"2");
}

#[tokio::test]
async fn a_snapshot_takes_the_oldest_version_and_allows_for_the_clocks() {
    let backup = Backup::start().await;
    let taken = Utc::now() - TimeDelta::days(1);
    let name = |path: &str| FileNameDto {
        save_point: None,
        path: path.into(),
    };
    // Only versions dated after the snapshot: the oldest.
    backup.keep(None, "late", b"first", taken + TimeDelta::hours(2));
    backup.keep(None, "late", b"second", taken + TimeDelta::hours(3));
    // Deleted just before the snapshot by the clock of this server, and long before.
    for (path, ahead) in [("within", 59), ("beyond", 61)] {
        backup.keep(None, path, b"gone", taken - TimeDelta::days(1));
        *backup.now.lock().unwrap() = taken - TimeDelta::minutes(ahead);
        backup.store.remove(&name(path)).unwrap();
    }
    let files = backup.store.files_at(taken).unwrap();
    let chosen: Vec<_> = files
        .iter()
        .map(|file| (file.file.name.path.as_str(), file.file.sha256.clone()))
        .collect();
    let sha256 = |content: &[u8]| hex(&Sha256::digest(content));
    assert_eq!(chosen, [("late", sha256(b"first")), ("within", sha256(b"gone"))]);
}

#[tokio::test]
async fn a_snapshot_takes_the_version_put_there_last_whatever_the_modified_dates() {
    let backup = Backup::start().await;
    let taken = Utc::now() - TimeDelta::days(1);
    let hours = |hours: i64| taken + TimeDelta::hours(hours);
    // Each version: content, modified date and date it was put there, in hours from the snapshot.
    type Versions = &'static [(&'static [u8], i64, Option<i64>)];
    let cases: [(&str, Versions, &[u8]); 9] = [
        ("dated between", &[(b"1", -9, Some(-9)), (b"2", -5, Some(2))], b"1"),
        ("dated before", &[(b"1", -5, Some(-5)), (b"2", -9, Some(-2))], b"2"),
        ("dated ahead", &[(b"1", 99, Some(-5)), (b"2", 98, Some(-2))], b"2"),
        (
            "touched since",
            &[(b"1", -9, Some(-9)), (b"2", -5, Some(-5)), (b"2", 3, Some(3))],
            b"2",
        ),
        (
            "nothing after",
            &[(b"1", -9, Some(-9)), (b"2", -8, Some(2)), (b"3", -7, None)],
            b"1",
        ),
        // From before the dates were told.
        ("not told first", &[(b"1", -9, None), (b"2", -5, Some(2))], b"1"),
        ("not told", &[(b"1", -9, None), (b"2", -5, None)], b"2"),
        // Moved with its folder, or on a file system without such dates.
        ("gone back", &[(b"1", -5, Some(-5)), (b"2", -9, Some(-9))], b"1"),
        ("gone back, later", &[(b"1", -9, Some(-6)), (b"2", -5, Some(-7))], b"2"),
    ];
    // Replaced after the snapshot by the clock of this server.
    *backup.now.lock().unwrap() = hours(4);
    for (path, versions, _) in cases {
        for (content, modified, changed) in versions {
            backup.keep_changed(None, path, content, hours(*modified), changed.map(hours));
        }
    }
    let files = backup.store.files_at(taken).unwrap();
    for (path, _, expected) in cases {
        let chosen = files.iter().find(|file| file.file.name.path == path).unwrap();
        assert_eq!(chosen.file.sha256, hex(&Sha256::digest(expected)), "{path}");
    }
}

/// A server naming one snapshot, and sending `database` whole whatever is asked.
async fn naming(size: u64, sha256: &str, database: &'static str) -> (TempDir, Source) {
    let inventory = json!({"files": [], "snapshots": [
        {"taken": "2026-12-16T10:00:00Z", "size": size, "sha256": sha256}]});
    let app = Router::new()
        .route("/inventory", get(async move || inventory.to_string()))
        .route("/database", get(async move || database));
    lying(app).await
}

#[tokio::test]
async fn a_snapshot_that_cannot_be_received_is_refused() {
    let sha256 = hex(&Sha256::digest(b"database"));
    let new = tempfile::tempdir().unwrap();
    let options = options(new.path(), &[]);

    let (_folder, source) = naming(8, "../../escaped", "database").await;
    let refused = restore(source, &options).await;
    assert!(matches!(refused, Err(RestoreError::Name(_))), "{refused:?}");

    #[cfg(unix)]
    {
        let (_folder, source) = naming(u64::MAX / 2, &sha256, "database").await;
        let refused = restore(source, &options).await;
        assert!(matches!(refused, Err(RestoreError::Space { .. })), "{refused:?}");
    }

    // Appending a whole answer to what is held would damage it.
    let partial = new.path().join(format!(".{sha256}.manax-restore"));
    fs::write(&partial, b"data").unwrap();
    let (_folder, source) = naming(8, &sha256, "database").await;
    let error = restore(source, &options).await.unwrap_err();
    assert!(error.to_string().contains("range asked was ignored"), "{error}");
    assert_eq!(fs::read(&partial).unwrap(), b"data");
}
