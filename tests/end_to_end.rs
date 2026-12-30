//! The main server and the backup server end to end: a library generated through the API of a real `manax-server`,
//! copied over TLS, restored elsewhere and compared file by file and row by row. The data comes from fixed seeds, so a
//! failure repeats.
//!
//! Linux only: some generated names are not allowed, or not told apart, by the file systems of others.
#![cfg(target_os = "linux")]

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::http::{Method, StatusCode};
use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use diesel::sql_types::{BigInt, Text};
use manax_backup::client::Client;
use manax_backup::identity::Identity;
use manax_backup::restore::{Options, Report, RestoreError, Source, restore};
use manax_backup::store::Store;
use manax_backup::{routes, server};
use manax_library::backup::client::hex;
use manax_library::chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use manax_library::dto::backup::BackupError;
use manax_library::dto::feature::FeatureType;
use manax_server::backup::sync::{self, Syncer};
use manax_server::config::Config;
use manax_server::db::{Database, DbError};
use manax_server::features::Features;
use manax_server::settings::Settings;
use manax_server::{AppState, router};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PASSWORD: &str = "Correct-Horse-9";

// Generated data

/// SplitMix64: the same numbers for a seed, everywhere.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, end: usize) -> usize {
        (self.next() % end as u64) as usize
    }

    fn bytes(&mut self, length: usize) -> Vec<u8> {
        let mut bytes: Vec<u8> = (0..length.div_ceil(8))
            .flat_map(|_| self.next().to_le_bytes())
            .collect();
        bytes.truncate(length);
        bytes
    }

    /// A WebP by its header, the only part the main server reads, then noise.
    fn image(&mut self) -> Vec<u8> {
        let noise = self.below(3000);
        let mut image = b"RIFF\0\0\0\0WEBPVP8X\x0a\0\0\0\0\0\0\0\x27\0\0\x3b\0\0".to_vec();
        image.extend(self.bytes(noise));
        let length = (image.len() - 8) as u32;
        image[4..8].copy_from_slice(&length.to_le_bytes());
        image
    }

    fn chapter(&mut self) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for page in 0..=self.below(4) {
            zip.start_file(format!("{page}.webp"), zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(&self.image()).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }
}

/// Names a person may give a file in the folder of a serie: what a URL, a shell or a path would take for something else.
fn odd_names() -> Vec<String> {
    let mut names: Vec<String> = [
        "notes.txt",
        "漫画 ünïcödé 🦀.txt",
        // The same letter written in two ways: two files.
        "\u{e9}",
        "e\u{301}",
        " spaces  around ",
        "100%25&savePoint=9&path=x+y#z?.txt",
        "\"quotes\" 'and' `more`; $HOME",
        "back\\slash",
        "two\nlines",
        ".hidden",
        "..dots..",
        "...",
        "-rf",
        "~",
        "manax.db",
        "deep/er/and/deep er/still/file",
        "deep/er/file",
    ]
    .map(str::to_owned)
    .to_vec();
    names.push("n".repeat(255));
    names
}

/// Around the pieces files are read and sent in, and nothing at all.
const ODD_SIZES: [usize; 7] = [0, 1, 16_384, 65_535, 65_536, 65_537, 131_072];

fn odd_dates() -> Vec<SystemTime> {
    [
        "1970-01-01T00:00:00Z",
        "1969-12-31T23:59:58.5Z",
        "1901-12-13T20:45:52Z",
        "2001-09-09T01:46:40.123456789Z",
        "2020-02-29T23:59:59.999999999Z",
        "2038-01-19T03:14:08.000000001Z",
        "2150-01-01T00:00:00Z",
    ]
    .map(|date| date.parse::<DateTime<Utc>>().unwrap().into())
    .to_vec()
}

fn set_modified(path: &Path, modified: SystemTime) {
    fs::File::open(path).unwrap().set_modified(modified).unwrap();
}

fn write(path: &Path, content: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

// What there is to compare

type Name = (Option<i64>, String);

/// A main server's data as the copy must give it back: not the paths of its save points, which a restore changes.
struct Contents {
    save_points: Vec<(i64, String)>,
    files: BTreeMap<Name, (Vec<u8>, SystemTime)>,
    /// Each table, and each of its rows.
    rows: Vec<String>,
}

#[derive(QueryableByName)]
struct Line {
    #[diesel(sql_type = Text)]
    line: String,
}

fn lines(connection: &mut SqliteConnection, query: &str) -> Vec<String> {
    let lines: Vec<Line> = diesel::sql_query(query).load(connection).unwrap();
    lines.into_iter().map(|line| line.line).collect()
}

fn rows(connection: &mut SqliteConnection) -> Vec<String> {
    let mut rows = lines(
        connection,
        "SELECT type || ' ' || name || ' ' || coalesce(sql, '') AS line FROM sqlite_master ORDER BY type, name",
    );
    let tables = lines(
        connection,
        // The journal of the copy itself moves on while it is copied.
        "SELECT name AS line FROM sqlite_master WHERE type = 'table' AND name != 'backup_changes' ORDER BY name",
    );
    for table in tables {
        let columns: Vec<String> = lines(
            connection,
            &format!("SELECT name AS line FROM pragma_table_info('{table}') ORDER BY cid"),
        )
        .into_iter()
        .filter(|column| (table.as_str(), column.as_str()) != ("save_points", "path"))
        .map(|column| format!("quote(\"{column}\")"))
        .collect();
        let query = format!(
            "SELECT '{table}: ' || {} AS line FROM \"{table}\" ORDER BY 1",
            columns.join(" || ', ' || ")
        );
        rows.extend(lines(connection, &query));
    }
    rows.retain(|row| !row.starts_with("sqlite_sequence: 'backup_changes'"));
    rows
}

/// The files under `root`, by their path in it. As the copy does, follows links to files alone, and leaves out what is
/// not UTF-8.
fn files_under(root: &Path) -> BTreeMap<String, (Vec<u8>, SystemTime)> {
    let mut files = BTreeMap::new();
    let mut folders = vec![root.to_owned()];
    while let Some(folder) = folders.pop() {
        for entry in fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let Ok(metadata) = fs::metadata(&path) else { continue };
            if entry.file_type().unwrap().is_dir() {
                folders.push(path);
            } else if metadata.is_file()
                && let Some(name) = path.strip_prefix(root).unwrap().to_str()
            {
                let file = (fs::read(&path).unwrap(), metadata.modified().unwrap());
                files.insert(name.to_owned(), file);
            }
        }
    }
    files
}

fn connect(data: &Path) -> SqliteConnection {
    let mut connection = SqliteConnection::establish(data.join("manax.db").to_str().unwrap()).unwrap();
    connection.batch_execute("PRAGMA busy_timeout = 5000").unwrap();
    connection
}

impl Contents {
    /// Of a data folder, and of the save points its database names.
    fn of(data: &Path) -> Self {
        let save_points = Self::save_points_of(data);
        let mut connection = connect(data);
        let mut files = BTreeMap::new();
        for (name, file) in files_under(data) {
            if !name.starts_with("manax.db") && name != "backup.json" {
                files.insert((None, name), file);
            }
        }
        for (id, path) in &save_points {
            for (name, file) in files_under(Path::new(path)) {
                files.insert((Some(*id), name), file);
            }
        }
        Self {
            save_points,
            files,
            rows: rows(&mut connection),
        }
    }

    /// The id and the path of each.
    fn save_points_of(data: &Path) -> Vec<(i64, String)> {
        #[derive(QueryableByName)]
        struct SavePoint {
            #[diesel(sql_type = BigInt)]
            id: i64,
            #[diesel(sql_type = Text)]
            path: String,
        }
        let rows: Vec<SavePoint> = diesel::sql_query("SELECT id, path FROM save_points ORDER BY id")
            .load(&mut connect(data))
            .unwrap();
        rows.into_iter().map(|row| (row.id, row.path)).collect()
    }

    fn names(&self) -> BTreeSet<&Name> {
        self.files.keys().collect()
    }

    fn assert_same_rows(&self, restored: &Contents, when: &str) {
        for (expected, row) in self.rows.iter().zip(&restored.rows) {
            assert_eq!(row, expected, "{when}");
        }
        assert_eq!(restored.rows.len(), self.rows.len(), "{when}");
    }

    /// The same files, dates included, and rows.
    fn assert_restored_as(&self, restored: &Contents, when: &str) {
        assert_eq!(restored.names(), self.names(), "{when}");
        for (name, (content, modified)) in &self.files {
            let (found, date) = &restored.files[name];
            assert!(found == content, "{when}: the content of {name:?} differs");
            assert_eq!(date, modified, "{when}: {name:?}");
        }
        self.assert_same_rows(restored, when);
    }

    /// Every file, with its content, and the same rows. A restore of an older snapshot also brings what came after it:
    /// returns the names of these.
    fn assert_restored_in<'a>(&self, restored: &'a Contents, when: &str) -> BTreeSet<&'a Name> {
        for (name, (content, _)) in &self.files {
            let (found, _) = restored
                .files
                .get(name)
                .unwrap_or_else(|| panic!("{when}: {name:?} is missing"));
            assert!(found == content, "{when}: the content of {name:?} differs");
        }
        self.assert_same_rows(restored, when);
        let more = restored.files.keys().filter(|name| !self.files.contains_key(*name));
        more.collect()
    }
}

// The backup server

struct Backup {
    folder: TempDir,
    store: Arc<Store>,
    address: String,
    identity: Identity,
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl Backup {
    async fn start() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let now = Arc::new(Mutex::new(Utc::now()));
        let clock = now.clone();
        let store = Arc::new(Store::open_with_clock(folder.path(), Box::new(move || *clock.lock().unwrap())).unwrap());
        let identity = Identity::load_or_generate(folder.path()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let app = routes::router(store.clone(), &identity.key);
        tokio::spawn(server::serve(
            listener,
            identity.tls.clone(),
            app,
            std::future::pending(),
        ));
        Self {
            folder,
            store,
            address,
            identity,
            now,
        }
    }

    fn settings(&self) -> Value {
        settings(&self.address, &self.identity)
    }

    async fn remote(&self) -> Source {
        let client = Client::connect(&self.address, &self.identity.key, &self.identity.fingerprint);
        Source::Remote(Box::new(client.await.unwrap()))
    }

    /// As an export on the backup machine reads it.
    fn local(&self) -> Source {
        Source::Local(Arc::new(Store::open(self.folder.path()).unwrap()))
    }

    /// Makes the newest snapshot one taken at `taken`: the main server takes another after an hour, by a clock that
    /// tests cannot move.
    fn date_last_snapshot(&self, taken: DateTime<Utc>) {
        let last = self.store.inventory().unwrap().snapshots.remove(0).taken;
        let file = |date: DateTime<Utc>| {
            let name = date.format("%Y%m%dT%H%M%S%.9fZ.db").to_string();
            self.folder.path().join("snapshots").join(name)
        };
        fs::rename(file(last), file(taken)).unwrap();
        let index = self.folder.path().join("backup.db");
        let mut connection = SqliteConnection::establish(index.to_str().unwrap()).unwrap();
        let changed = diesel::sql_query("UPDATE snapshots SET taken = ? WHERE taken = ?")
            .bind::<Text, _>(taken.to_rfc3339_opts(SecondsFormat::Nanos, true))
            .bind::<Text, _>(last.to_rfc3339_opts(SecondsFormat::Nanos, true))
            .execute(&mut connection)
            .unwrap();
        assert_eq!(changed, 1);
    }

    /// Dates of `when` what the main server says was put there since `since`: tests cannot move that date.
    fn date_changes(&self, since: SystemTime, when: DateTime<Utc>) {
        let stamp = |date: DateTime<Utc>| date.to_rfc3339_opts(SecondsFormat::Nanos, true);
        let index = self.folder.path().join("backup.db");
        let mut connection = SqliteConnection::establish(index.to_str().unwrap()).unwrap();
        diesel::sql_query("UPDATE files SET changed = ? WHERE changed >= ?")
            .bind::<Text, _>(stamp(when))
            .bind::<Text, _>(stamp(since.into()))
            .execute(&mut connection)
            .unwrap();
    }

    fn deleted(&self) -> usize {
        fs::read_dir(self.folder.path().join("deleted")).unwrap().count()
    }

    /// Holds exactly these files, by its index and on its disk.
    fn assert_holds(&self, contents: &Contents) {
        let held = self.store.inventory().unwrap().files;
        let names: BTreeSet<Name> = held
            .iter()
            .map(|file| (file.name.save_point, file.name.path.clone()))
            .collect();
        assert_eq!(names.iter().collect::<BTreeSet<_>>(), contents.names());
        for file in held {
            let (content, modified) = &contents.files[&(file.name.save_point, file.name.path.clone())];
            let on_disk = fs::read(self.store.held_file(&file.name).unwrap().unwrap()).unwrap();
            assert!(on_disk == *content, "the content of {:?} differs", file.name);
            assert_eq!(file.sha256, hex(&Sha256::digest(content)), "{:?}", file.name);
            assert_eq!(file.modified, DateTime::<Utc>::from(*modified), "{:?}", file.name);
        }
        assert_eq!(fs::read_dir(self.folder.path().join("partial")).unwrap().count(), 0);
    }
}

fn settings(address: &str, identity: &Identity) -> Value {
    json!({"address": address, "key": identity.key, "fingerprint": identity.fingerprint, "retentionDays": 30})
}

struct Restored {
    data: PathBuf,
    report: Report,
    contents: Contents,
    _folder: TempDir,
}

/// Restores in new folders, with each save point of `like` in another place.
async fn try_restore(source: Source, like: &Contents, at: Option<DateTime<Utc>>) -> Result<Restored, RestoreError> {
    let folder = tempfile::tempdir().unwrap();
    let data = folder.path().join("new data");
    let maps = like
        .save_points
        .iter()
        .map(|(id, path)| (path.into(), folder.path().join(format!("new=save {id}"))))
        .collect();
    let options = Options {
        data: data.clone(),
        maps,
        at,
    };
    let report = restore(source, &options).await?;
    assert!(!data.join("backup.json").exists(), "the key of the backup was copied");
    Ok(Restored {
        contents: Contents::of(&data),
        data,
        report,
        _folder: folder,
    })
}

async fn restored(source: Source, like: &Contents, at: Option<DateTime<Utc>>) -> Restored {
    try_restore(source, like, at)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

// The main server

struct Main {
    data: PathBuf,
    state: AppState,
    url: String,
    token: String,
    http: reqwest::Client,
}

#[derive(Clone, Copy)]
enum Owner {
    Claims,
    SignsIn,
}

impl Main {
    async fn start(data: &Path, owner: Owner) -> Self {
        let config = Config {
            data_dir: data.to_owned(),
            listen: "127.0.0.1:0".parse().unwrap(),
            trusted_proxies: Vec::new(),
            development: false,
        };
        let database = Database::open(&config.database_path()).unwrap();
        let (settings, limits) = (Settings::load(data).unwrap(), Settings::load(data).unwrap());
        let features = Features::load(data).unwrap();
        let state = AppState::new(database, config, settings, limits, features);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(manax_server::server::serve(
            listener,
            router(state.clone()),
            manax_server::server::Limits::default(),
            Vec::new(),
            std::future::pending(),
        ));
        let mut main = Self {
            data: data.to_owned(),
            state,
            url,
            token: String::new(),
            http: reqwest::Client::new(),
        };
        let route = match owner {
            Owner::Claims => "/api/auth/claim",
            Owner::SignsIn => "/api/auth/login",
        };
        let signed_in = main
            .json(Method::POST, route, json!({"username": "owner", "password": PASSWORD}))
            .await;
        main.token = signed_in["accessToken"].as_str().unwrap().to_owned();
        main
    }

    async fn send(&self, method: Method, route: &str, kind: &str, body: Vec<u8>) -> (StatusCode, Vec<u8>) {
        let mut request = self.http.request(method, format!("{}{route}", self.url));
        if !self.token.is_empty() {
            request = request.bearer_auth(&self.token);
        }
        let answer = request.header("content-type", kind).body(body).send().await.unwrap();
        (answer.status(), answer.bytes().await.unwrap().to_vec())
    }

    async fn json(&self, method: Method, route: &str, body: Value) -> Value {
        let named = format!("{method} {route}");
        let (status, answer) = self
            .send(method, route, "application/json", body.to_string().into_bytes())
            .await;
        let text = String::from_utf8_lossy(&answer);
        assert!(status.is_success(), "{named}: {status} {text}");
        serde_json::from_slice(&answer).unwrap_or(Value::Null)
    }

    async fn get(&self, route: &str) -> (StatusCode, Vec<u8>) {
        self.send(Method::GET, route, "application/json", Vec::new()).await
    }

    async fn delete(&self, route: &str) {
        self.json(Method::DELETE, route, Value::Null).await;
    }

    async fn upload(&self, method: Method, route: &str, fields: &[(&str, String)], file: &[u8]) {
        let mut body = Vec::new();
        for (name, value) in fields {
            write!(
                body,
                "--part\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
            )
            .unwrap();
        }
        body.extend(b"--part\r\nContent-Disposition: form-data; name=\"file\"; filename=\"file\"\r\n\r\n");
        body.extend(file);
        body.extend(b"\r\n--part--\r\n");
        let (status, answer) = self
            .send(method, route, "multipart/form-data; boundary=part", body)
            .await;
        let text = String::from_utf8_lossy(&answer);
        assert!(status.is_success(), "{route}: {status} {text}");
    }

    async fn add_chapter(&self, serie: i64, number: i64, file: &[u8]) {
        let fields = [("serieId", serie.to_string()), ("number", number.to_string())];
        self.upload(Method::POST, "/api/chapters", &fields, file).await;
    }

    async fn replace_chapter(&self, serie: i64, number: i64, file: &[u8]) {
        let fields = [("serieId", serie.to_string()), ("number", number.to_string())];
        self.upload(Method::POST, "/api/chapters/replacements", &fields, file)
            .await;
    }

    async fn set_image(&self, route: &str, file: &[u8]) {
        self.upload(Method::PUT, route, &[], file).await;
    }

    async fn sql(&self, statements: String) {
        let ran = self.state.db.run(move |connection| -> Result<(), DbError> {
            connection.batch_execute(&statements)?;
            Ok(())
        });
        ran.await.unwrap();
    }

    async fn number(&self, query: String) -> i64 {
        #[derive(QueryableByName)]
        struct Number {
            #[diesel(sql_type = BigInt)]
            number: i64,
        }
        let found = self.state.db.run(move |connection| -> Result<i64, DbError> {
            let found: Number = diesel::sql_query(query).get_result(connection)?;
            Ok(found.number)
        });
        found.await.unwrap()
    }

    async fn chapter_id(&self, serie: i64, number: i64) -> i64 {
        let query = format!("SELECT id AS number FROM chapters WHERE serie_id = {serie} AND number = {number}");
        self.number(query).await
    }

    async fn add_save_point(&self, folder: &Path) -> i64 {
        fs::create_dir_all(folder).unwrap();
        let path = json!({"path": folder.to_str().unwrap()});
        let id = self.json(Method::POST, "/api/save-points", path).await;
        id.as_i64().unwrap()
    }

    /// On that save point: the server chooses by the free space, the same for all here, and makes the folder there.
    async fn add_serie(&self, (save_point, folder): &(i64, PathBuf), title: &str) -> i64 {
        let id = self.json(Method::POST, "/api/series", json!({"title": title})).await;
        let id = id.as_i64().unwrap();
        for (_, path) in Contents::save_points_of(&self.data) {
            let _ = fs::remove_dir(Path::new(&path).join(id.to_string()));
        }
        fs::create_dir_all(folder.join(id.to_string())).unwrap();
        self.sql(format!(
            "UPDATE series SET save_point_id = {save_point} WHERE id = {id}"
        ))
        .await;
        id
    }

    async fn add_person(&self, pseudonym: &str) -> i64 {
        let person = json!({"firstName": "Zoë", "lastName": "O'Neil", "pseudonym": pseudonym});
        let id = self.json(Method::POST, "/api/persons", person).await;
        id.as_i64().unwrap()
    }

    async fn back_up_to(&self, settings: Value) {
        self.json(Method::PUT, "/api/backup/settings", settings).await;
    }

    async fn status(&self) -> Value {
        self.json(Method::GET, "/api/backup/status", Value::Null).await
    }

    /// A pass on a new connection, which compares everything and leaves nothing to copy.
    async fn copy(&self) {
        Syncer::new(self.state.clone()).pass().await.unwrap();
        let status = self.status().await;
        assert_eq!(status["lastError"], Value::Null, "{status}");
        assert_eq!(status["pendingChanges"], 0, "{status}");
    }

    fn contents(&self) -> Contents {
        Contents::of(&self.data)
    }
}

struct Serie {
    id: i64,
    folder: PathBuf,
    chapters: BTreeSet<i64>,
    specials: Vec<i64>,
    /// Put in its folder by hand.
    by_hand: BTreeSet<String>,
}

/// A main server and what was put in it.
struct Library {
    main: Main,
    random: Random,
    save_points: Vec<(i64, PathBuf)>,
    series: Vec<Serie>,
    persons: Vec<i64>,
    root: TempDir,
}

impl Library {
    /// Every feature on, two save points, nothing in them.
    async fn empty(seed: u64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let main = Main::start(&root.path().join("data"), Owner::Claims).await;
        let features: Vec<Value> = FeatureType::ALL
            .iter()
            .map(|key| json!({"key": *key as i32, "value": true}))
            .collect();
        main.json(Method::PUT, "/api/features", json!(features)).await;
        let mut save_points = Vec::new();
        for name in ["save", "disque n°2 'été' = 漫画"] {
            let folder = root.path().join(name);
            save_points.push((main.add_save_point(&folder).await, folder));
        }
        Self {
            main,
            random: Random(seed),
            save_points,
            series: Vec::new(),
            persons: Vec::new(),
            root,
        }
    }

    /// With series in both save points, a chapter of each kind, images, and rows of every sort of text.
    async fn generate(seed: u64) -> Self {
        let mut library = Self::empty(seed).await;
        for _ in 0..4 {
            library.add_serie().await;
        }
        for index in 0..library.series.len() {
            library.add_chapter(index).await;
            library.add_chapter(index).await;
            library.add_special(index).await;
            library.set_serie_image(index, "poster").await;
        }
        library.set_serie_image(0, "banner").await;
        library.add_person().await;
        library.add_person().await;
        library.change_settings().await;
        let serie = library.series[0].id;
        library
            .main
            .sql(format!(
                "INSERT INTO libraries (id, name, creation) VALUES (1, 'L''été; DROP TABLE x --', '2020-01-01T00:00:00');
                 INSERT INTO tags (id, name, color_argb) VALUES (1, '', -1), (2, '漫画' || char(10) || '🦀', 2147483647);
                 INSERT INTO serie_tags (serie_id, tag_id) VALUES ({serie}, 1), ({serie}, 2);
                 INSERT INTO alternative_titles (serie_id, name, language) VALUES ({serie}, 'é', 'fr'), ({serie}, 'e' || char(769), 'fr');
                 INSERT INTO users (id, username, password_hash, role, creation, age_rating_id)
                     VALUES (77, 'lecteur', 'x', 1, '2020-01-01T00:00:00', 1);
                 INSERT INTO reads (chapter_id, user_id, page, date)
                     SELECT id, 77, 9223372036854775807, '1970-01-01T00:00:00' FROM chapters;"
            ))
            .await;
        library
    }

    /// Adds files as only a person with access to the disk makes them, in the folder of the first serie.
    fn add_odd_files(&mut self) {
        let folder = self.series[0].folder.clone();
        for (index, name) in odd_names().into_iter().enumerate() {
            let size = self.random.below(5000);
            let path = folder.join(&name);
            write(&path, &self.random.bytes(size));
            let dates = odd_dates();
            set_modified(&path, dates[index % dates.len()]);
        }
        for size in ODD_SIZES {
            write(&folder.join(format!("{size} bytes")), &self.random.bytes(size));
        }
        write(&folder.join("large"), &self.random.bytes(3_000_001));
        // One content under several names, in both save points.
        let same = self.random.bytes(70_000);
        for (serie, name) in [(0, "same"), (0, "sub/same"), (1, "same")] {
            write(&self.series[serie].folder.join(name), &same);
        }
        symlink(folder.join("same"), folder.join("link to a file")).unwrap();
        // None of these is copied, nor stops the copy.
        symlink(folder.join("sub"), folder.join("link to a folder")).unwrap();
        symlink("nowhere", folder.join("link to nothing")).unwrap();
        symlink(&folder, folder.join("sub/link to its parent")).unwrap();
        fs::create_dir_all(folder.join("empty/folder")).unwrap();
        fs::write(folder.join(OsStr::from_bytes(b"not utf-8 \xff")), b"skipped").unwrap();
    }

    async fn add_serie(&mut self) {
        let save_point = &self.save_points[self.series.len() % 2];
        let id = self.main.add_serie(save_point, "Série “漫画” 🦀").await;
        let folder = save_point.1.join(id.to_string());
        self.series.push(Serie {
            id,
            folder,
            chapters: BTreeSet::new(),
            specials: Vec::new(),
            by_hand: BTreeSet::new(),
        });
    }

    async fn add_chapter(&mut self, index: usize) {
        let file = self.random.chapter();
        let serie = &mut self.series[index];
        // The first number free, so that one deleted comes back.
        let number = (0..).find(|number| !serie.chapters.contains(number)).unwrap();
        self.main.add_chapter(serie.id, number, &file).await;
        serie.chapters.insert(number);
    }

    async fn add_special(&mut self, index: usize) {
        let file = self.random.chapter();
        let serie = &mut self.series[index];
        let fields = [("serieId", serie.id.to_string()), ("title", "Bonus été".to_owned())];
        self.main
            .upload(Method::POST, "/api/chapters/specials", &fields, &file)
            .await;
        let id = self
            .main
            .number("SELECT max(id) AS number FROM special_chapters".into())
            .await;
        serie.specials.push(id);
    }

    async fn set_serie_image(&mut self, index: usize, kind: &str) {
        let image = self.random.image();
        let route = format!("/api/series/{}/{kind}", self.series[index].id);
        self.main.set_image(&route, &image).await;
    }

    async fn add_person(&mut self) {
        let pseudonym = format!("Plume {}", self.random.next());
        let id = self.main.add_person(&pseudonym).await;
        self.persons.push(id);
        self.set_person_poster(id).await;
    }

    async fn set_person_poster(&mut self, id: i64) {
        let image = self.random.image();
        self.main.set_image(&format!("/api/persons/{id}/poster"), &image).await;
    }

    async fn change_settings(&mut self) {
        let mut settings = self.main.json(Method::GET, "/api/settings", Value::Null).await;
        settings["posterQuality"] = json!(1 + self.random.below(100));
        self.main.json(Method::PUT, "/api/settings", settings).await;
    }

    /// One change of any sort.
    async fn change(&mut self) {
        let index = self.random.below(self.series.len());
        match self.random.below(14) {
            0 => self.add_serie().await,
            1 if self.series.len() > 2 => {
                let serie = self.series.remove(index);
                self.main.delete(&format!("/api/series/{}", serie.id)).await;
            }
            2 | 3 => self.add_chapter(index).await,
            4 => {
                let file = self.random.chapter();
                if let Some(number) = self.series[index].chapters.last() {
                    self.main.replace_chapter(self.series[index].id, *number, &file).await;
                }
            }
            5 => {
                if let Some(number) = self.series[index].chapters.pop_first() {
                    let id = self.main.chapter_id(self.series[index].id, number).await;
                    self.main.delete(&format!("/api/chapters/{id}")).await;
                }
            }
            6 => self.add_special(index).await,
            7 => {
                if let Some(id) = self.series[index].specials.pop() {
                    self.main.delete(&format!("/api/chapters/{id}")).await;
                }
            }
            8 => self.set_serie_image(index, "poster").await,
            9 => self.set_serie_image(index, "banner").await,
            10 if !self.persons.is_empty() => {
                let person = self.random.below(self.persons.len());
                if self.random.below(2) == 0 {
                    self.set_person_poster(self.persons[person]).await;
                } else {
                    let id = self.persons.remove(person);
                    self.main.delete(&format!("/api/persons/{id}")).await;
                }
            }
            10 | 11 => self.add_person().await,
            12 => self.change_settings().await,
            _ => {
                let names = odd_names();
                let name = names[self.random.below(names.len())].clone();
                let size = self.random.below(5000);
                let content = self.random.bytes(size);
                let serie = &mut self.series[index];
                let path = serie.folder.join(&name);
                if serie.by_hand.remove(&name) {
                    fs::remove_file(path).unwrap();
                } else {
                    write(&path, &content);
                    serie.by_hand.insert(name);
                }
            }
        }
    }

    /// Dates of `when` what was written since `since`.
    fn date_changes(&self, since: SystemTime, when: DateTime<Utc>) {
        let roots = self.save_points.iter().map(|(_, folder)| folder);
        for root in roots.chain([&self.main.data]) {
            for (name, (_, modified)) in files_under(root) {
                if modified >= since
                    && !name.starts_with("manax.db-")
                    && (root != &self.main.data || name != "manax.db")
                {
                    set_modified(&root.join(name), when.into());
                }
            }
        }
    }
}

/// A library copied to a new backup server.
async fn copied(seed: u64) -> (Library, Backup) {
    let library = Library::generate(seed).await;
    let backup = Backup::start().await;
    library.main.back_up_to(backup.settings()).await;
    library.main.copy().await;
    (library, backup)
}

// Tests

#[tokio::test]
async fn everything_generated_comes_back() {
    let mut library = Library::generate(1).await;
    library.add_odd_files();
    let backup = Backup::start().await;
    library.main.back_up_to(backup.settings()).await;
    let before = library.main.contents();
    library.main.copy().await;
    backup.assert_holds(&before);

    for (source, when) in [(backup.remote().await, "restore"), (backup.local(), "export")] {
        let new = restored(source, &before, None).await;
        before.assert_restored_as(&new.contents, when);
        let counts = (new.report.restored, new.report.kept, new.report.skipped);
        assert_eq!(counts, (before.files.len(), 0, 0), "{when}");

        // The new server answers as the old one did.
        let main = Main::start(&new.data, Owner::SignsIn).await;
        let mut routes: Vec<String> = ["/api/settings", "/api/limits", "/api/features", "/api/persons"]
            .map(str::to_owned)
            .to_vec();
        for serie in &library.series {
            routes.push(format!("/api/series/{}", serie.id));
            routes.push(format!("/api/series/{}/poster", serie.id));
            for number in &serie.chapters {
                let id = library.main.chapter_id(serie.id, *number).await;
                routes.push(format!("/api/chapters/{id}/archive"));
                routes.push(format!("/api/chapters/{id}/pages/0"));
            }
            routes.extend(serie.specials.iter().map(|id| format!("/api/chapters/{id}/archive")));
        }
        routes.push(format!("/api/series/{}/banner", library.series[0].id));
        routes.extend(library.persons.iter().map(|id| format!("/api/persons/{id}/poster")));
        for route in routes {
            let (old, new) = (library.main.get(&route).await, main.get(&route).await);
            assert_eq!(old.0, StatusCode::OK, "{route}");
            assert!(old == new, "{when}: {route} differs");
        }
    }
}

#[tokio::test]
async fn a_server_with_nothing_in_it_comes_back() {
    let root = tempfile::tempdir().unwrap();
    let main = Main::start(&root.path().join("data"), Owner::Claims).await;
    let backup = Backup::start().await;
    main.back_up_to(backup.settings()).await;
    main.copy().await;
    let before = main.contents();
    let new = restored(backup.remote().await, &before, None).await;
    before.assert_restored_as(&new.contents, "without a save point");
    Main::start(&new.data, Owner::SignsIn).await;

    // Then an empty save point: its folder is made anew.
    main.add_save_point(&root.path().join("save")).await;
    backup.date_last_snapshot(Utc::now() - TimeDelta::days(1));
    main.copy().await;
    let before = main.contents();
    let new = restored(backup.remote().await, &before, None).await;
    before.assert_restored_as(&new.contents, "with an empty save point");
    assert!(Path::new(&new.contents.save_points[0].1).is_dir());
}

/// A library changed at random, copied once a day, `days` days in a row, the last one today. Returns the date of each
/// snapshot, with what there was then.
async fn history(seed: u64, days: usize) -> (Library, Backup, Vec<(DateTime<Utc>, Contents)>) {
    let start = SystemTime::now() - Duration::from_secs(60);
    let now = Utc::now();
    let mut library = Library::generate(seed).await;
    let backup = Backup::start().await;
    library.main.back_up_to(backup.settings()).await;
    let mut taken = Vec::new();
    for day in 0..days {
        if day > 0 {
            for _ in 0..12 {
                library.change().await;
            }
        }
        // Changed and deleted two hours before the snapshot: more than the clocks may differ.
        let snapshot = now - TimeDelta::days((days - 1 - day) as i64);
        let changed = snapshot - TimeDelta::hours(2);
        library.date_changes(start, changed);
        *backup.now.lock().unwrap() = changed;
        let contents = library.main.contents();
        library.main.copy().await;
        backup.date_changes(start, changed);
        backup.assert_holds(&contents);
        if day + 1 < days {
            backup.date_last_snapshot(snapshot);
        }
        taken.push((snapshot, contents));
    }
    *backup.now.lock().unwrap() = now + TimeDelta::hours(1);
    (library, backup, taken)
}

async fn every_day_comes_back(seed: u64) {
    let (_library, backup, days) = history(seed, 6).await;
    backup.store.purge().unwrap();

    let (_, last) = days.last().unwrap();
    let new = restored(backup.remote().await, last, None).await;
    last.assert_restored_as(&new.contents, &format!("seed {seed}, the newest"));

    for (day, (taken, contents)) in days[..days.len() - 1].iter().enumerate() {
        let when = format!("seed {seed}, day {day}");
        // Any time before the next one.
        let at = Some(*taken + TimeDelta::hours(5));
        for source in [backup.remote().await, backup.local()] {
            let new = restored(source, contents, at).await;
            assert_eq!(new.report.taken, *taken, "{when}");
            for more in contents.assert_restored_in(&new.contents, &when) {
                let later = days[day..].iter().any(|(_, later)| later.files.contains_key(more));
                assert!(later, "{when}: {more:?} was never there after");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_day_of_a_random_history_comes_back() {
    let seeds: Vec<_> = (10..14).map(|seed| tokio::spawn(every_day_comes_back(seed))).collect();
    for seed in seeds {
        seed.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn what_the_retention_drops_leaves_the_rest_whole() {
    let (library, backup, days) = history(20, 5).await;
    let mut settings = backup.settings();
    settings["retentionDays"] = json!(2);
    library.main.back_up_to(settings).await;
    library.main.copy().await;
    assert_eq!(backup.store.retention().unwrap(), Some(2));
    let before = backup.deleted();
    backup.store.purge().unwrap();
    assert!(backup.deleted() < before);

    let (taken, contents) = &days[2];
    let gone = try_restore(backup.remote().await, contents, Some(*taken)).await;
    assert!(matches!(gone, Err(RestoreError::NoSnapshot)));
    let (taken, contents) = &days[3];
    let new = restored(backup.remote().await, contents, Some(*taken)).await;
    contents.assert_restored_in(&new.contents, "yesterday");
    let (_, contents) = &days[4];
    let new = restored(backup.remote().await, contents, None).await;
    contents.assert_restored_as(&new.contents, "today");
}

/// Passes on `each` bytes of a connection to `to`, both ways counted, then cuts it. Returns its address, and how many
/// it cut.
async fn breaking(to: String, each: i64) -> (String, Arc<AtomicUsize>) {
    async fn pump(from: &mut (impl AsyncRead + Unpin), to: &mut (impl AsyncWrite + Unpin), left: &AtomicI64) -> bool {
        let mut buffer = [0; 8192];
        loop {
            let read = match from.read(&mut buffer).await {
                Ok(0) | Err(_) => return false,
                Ok(read) => read as i64,
            };
            let passed = left.fetch_sub(read, Ordering::SeqCst).clamp(0, read);
            if to.write_all(&buffer[..passed as usize]).await.is_err() {
                return false;
            }
            if passed < read {
                return true;
            }
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let cut = Arc::new(AtomicUsize::new(0));
    let counted = cut.clone();
    tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            let (to, counted) = (to.clone(), counted.clone());
            tokio::spawn(async move {
                let mut server = TcpStream::connect(to).await.unwrap();
                let left = AtomicI64::new(each);
                let (mut from_client, mut to_client) = client.split();
                let (mut from_server, mut to_server) = server.split();
                let was_cut = tokio::select! {
                    cut = pump(&mut from_client, &mut to_server, &left) => cut,
                    cut = pump(&mut from_server, &mut to_client, &left) => cut,
                };
                if was_cut {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    });
    (address, cut)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_keeps_breaking_only_delays_the_copy_and_the_restore() {
    let mut library = Library::generate(30).await;
    library.add_odd_files();
    let backup = Backup::start().await;
    let (address, cut) = breaking(backup.address.clone(), 300_000).await;
    library.main.back_up_to(settings(&address, &backup.identity)).await;
    let before = library.main.contents();
    let mut syncer = Syncer::new(library.main.state.clone());
    let mut complete = false;
    for _ in 0..300 {
        let passed = syncer.pass().await;
        assert!(matches!(passed, Ok(()) | Err(BackupError::Unreachable)), "{passed:?}");
        let status = library.main.status().await;
        complete = passed.is_ok() && status["pendingChanges"] == 0 && status["lastError"].is_null();
        if complete {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(complete, "never copied: {}", library.main.status().await);
    assert!(cut.swap(0, Ordering::SeqCst) > 5);
    backup.assert_holds(&before);

    let new = tempfile::tempdir().unwrap();
    let options = Options {
        data: new.path().join("data"),
        maps: before
            .save_points
            .iter()
            .map(|(id, path)| (path.into(), new.path().join(id.to_string())))
            .collect(),
        at: None,
    };
    let mut report = None;
    for _ in 0..300 {
        let client = Client::connect(&address, &backup.identity.key, &backup.identity.fingerprint);
        let source = Source::Remote(Box::new(client.await.unwrap()));
        match restore(source, &options).await {
            Ok(done) => {
                report = Some(done);
                break;
            }
            Err(RestoreError::Client(_)) => assert!(!options.data.join("manax.db").exists()),
            Err(error) => panic!("{error}"),
        }
    }
    let report = report.expect("never restored");
    assert!(cut.load(Ordering::SeqCst) > 5);
    assert_eq!(report.restored + report.kept, before.files.len());
    assert!(report.kept > 0);
    // No half received file is left either.
    before.assert_restored_as(&Contents::of(&options.data), "after the cuts");
}

#[tokio::test]
async fn what_an_interrupted_send_left_is_completed_or_dropped() {
    let mut library = Library::generate(40).await;
    let backup = Backup::start().await;
    library.main.back_up_to(backup.settings()).await;
    let folder = library.series[0].folder.clone();
    for (name, damaged, held) in [
        ("half", false, 100_000),
        ("half damaged", true, 100_000),
        // Cut after the last byte, before the answer.
        ("whole", false, 200_000),
        ("whole damaged", true, 200_000),
    ] {
        let content = library.random.bytes(200_000);
        write(&folder.join(name), &content);
        let mut partial = content[..held].to_vec();
        if damaged {
            partial[held / 2] ^= 1;
        }
        fs::write(backup.store.partial(&hex(&Sha256::digest(&content))), partial).unwrap();
    }
    // The first refusal leaves the rest of the folder to the next pass.
    for _ in 0..2 {
        Syncer::new(library.main.state.clone()).pass().await.unwrap();
        assert_eq!(library.main.status().await["lastError"], BackupError::Other as i32);
    }
    library.main.copy().await;
    let before = library.main.contents();
    backup.assert_holds(&before);
    let new = restored(backup.remote().await, &before, None).await;
    before.assert_restored_as(&new.contents, "after the damage");
}

#[tokio::test]
async fn a_restored_server_goes_on_with_the_same_backup() {
    let (library, backup) = copied(50).await;
    let first = library.main.contents();
    let held = backup.store.inventory().unwrap();
    let new = restored(backup.remote().await, &first, None).await;

    let main = Main::start(&new.data, Owner::SignsIn).await;
    main.back_up_to(backup.settings()).await;
    main.copy().await;
    // Its files are the ones held: none is sent again, none deleted.
    assert_eq!(backup.store.inventory().unwrap(), held);
    assert_eq!(backup.deleted(), 0);

    // Then restored from in turn.
    let mut random = Random(51);
    let serie = library.series[0].id;
    main.replace_chapter(serie, 0, &random.chapter()).await;
    main.add_chapter(serie, 9, &random.chapter()).await;
    let person = main.add_person("Après").await;
    main.set_image(&format!("/api/persons/{person}/poster"), &random.image())
        .await;
    backup.date_last_snapshot(Utc::now() - TimeDelta::days(1));
    let second = main.contents();
    main.copy().await;
    let again = restored(backup.remote().await, &second, None).await;
    second.assert_restored_as(&again.contents, "the second restore");
}

#[tokio::test]
async fn files_changed_since_the_last_snapshot_come_back_as_its_database_knows_them() {
    let (library, backup) = copied(60).await;
    let before = library.main.contents();
    let main = &library.main;
    let mut random = Random(61);
    let (serie, other) = (&library.series[0], &library.series[1]);
    let (replaced, deleted) = (main.chapter_id(serie.id, 0).await, main.chapter_id(serie.id, 1).await);
    main.replace_chapter(serie.id, 0, &random.chapter()).await;
    main.delete(&format!("/api/chapters/{deleted}")).await;
    main.add_chapter(serie.id, 2, &random.chapter()).await;
    main.set_image(&format!("/api/series/{}/poster", serie.id), &random.image())
        .await;
    main.delete(&format!("/api/series/{}", other.id)).await;
    main.delete(&format!("/api/persons/{}", library.persons[0])).await;
    main.copy().await;
    assert_eq!(backup.store.inventory().unwrap().snapshots.len(), 1);

    let new = restored(backup.remote().await, &before, None).await;
    let more = before.assert_restored_in(&new.contents, "since the snapshot");
    let added = (Some(library.save_points[0].0), format!("{}/2.cbz", serie.id));
    assert_eq!(more, BTreeSet::from([&added]));

    // The chapter whose file alone came back can be uploaded again.
    let main = Main::start(&new.data, Owner::SignsIn).await;
    for id in [replaced, deleted] {
        assert_eq!(main.get(&format!("/api/chapters/{id}/archive")).await.0, StatusCode::OK);
    }
    let chapter = random.chapter();
    main.add_chapter(serie.id, 2, &chapter).await;
    let id = main.chapter_id(serie.id, 2).await;
    let (_, archive) = main.get(&format!("/api/chapters/{id}/archive")).await;
    assert!(archive == chapter);
}

#[tokio::test]
async fn what_is_created_after_a_restore_has_nothing_of_what_the_snapshot_did_not_know() {
    let (library, backup) = copied(70).await;
    let before = library.main.contents();
    let lost = library.main.add_serie(&library.save_points[1], "Lost").await;
    let image = Random(71).image();
    library
        .main
        .set_image(&format!("/api/series/{lost}/poster"), &image)
        .await;
    let lost = library.main.add_person("Lost").await;
    library
        .main
        .set_image(&format!("/api/persons/{lost}/poster"), &image)
        .await;
    library.main.copy().await;

    let new = restored(backup.remote().await, &before, None).await;
    let main = Main::start(&new.data, Owner::SignsIn).await;
    let created = main.json(Method::POST, "/api/series", json!({"title": "New"})).await;
    let (status, _) = main.get(&format!("/api/series/{created}/poster")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let created = main.add_person("New").await;
    let (status, _) = main.get(&format!("/api/persons/{created}/poster")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn an_unplugged_disk_is_restored_from_the_copy_made_before() {
    let (library, backup) = copied(80).await;
    let before = library.main.contents();
    let (_, disk) = &library.save_points[0];
    let missing = BackupError::SavePointMissing as i32;

    // Gone, then its mount point left empty, then written in.
    fs::rename(disk, library.root.path().join("away")).unwrap();
    for step in 0..3 {
        if step == 1 {
            fs::create_dir(disk).unwrap();
        }
        if step == 2 {
            fs::create_dir(&library.series[0].folder).unwrap();
            library
                .main
                .add_chapter(library.series[0].id, 7, &Random(81).chapter())
                .await;
        }
        Syncer::new(library.main.state.clone()).pass().await.unwrap();
        assert_eq!(library.main.status().await["lastError"], missing, "step {step}");
        let new = restored(backup.remote().await, &before, None).await;
        let more = before.assert_restored_in(&new.contents, &format!("step {step}"));
        assert_eq!(more.len(), usize::from(step == 2), "step {step}");
    }
}

#[tokio::test]
async fn series_moved_by_a_save_point_deletion_come_back_where_they_were_then() {
    let start = SystemTime::now() - Duration::from_secs(60);
    let library = Library::generate(90).await;
    let backup = Backup::start().await;
    library.main.back_up_to(backup.settings()).await;
    let now = Utc::now();
    let yesterday = now - TimeDelta::days(1);
    library.date_changes(start, yesterday - TimeDelta::hours(2));
    let before = library.main.contents();
    library.main.copy().await;
    backup.date_last_snapshot(yesterday);

    let gone = library.save_points[0].0;
    library.main.delete(&format!("/api/save-points/{gone}")).await;
    let count = format!("SELECT count(*) AS number FROM save_points WHERE id = {gone}");
    for _ in 0..500 {
        if library.main.number(count.clone()).await == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(library.main.number(count).await, 0, "the save point is not deleted");
    *backup.now.lock().unwrap() = now - TimeDelta::hours(2);
    let after = library.main.contents();
    assert_eq!(after.files.len(), before.files.len());
    library.main.copy().await;
    backup.assert_holds(&after);

    let new = restored(backup.remote().await, &after, None).await;
    after.assert_restored_as(&new.contents, "after the deletion");
    let old = restored(backup.remote().await, &before, Some(yesterday)).await;
    before.assert_restored_in(&old.contents, "before the deletion");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_library_changed_during_the_copy_ends_up_copied() {
    let mut library = Library::generate(100).await;
    library.add_odd_files();
    let backup = Backup::start().await;
    library.main.back_up_to(backup.settings()).await;
    let state = library.main.state.clone();
    // The first copy done, a pass is short: several run during the changes, which must not outrun them.
    library.main.copy().await;
    let changes = tokio::spawn(async move {
        for _ in 0..150 {
            library.change().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        library
    });
    let mut syncer = Syncer::new(state);
    let mut passes = 0;
    while !changes.is_finished() {
        syncer.pass().await.unwrap();
        passes += 1;
    }
    assert!(passes > 1);
    let library = changes.await.unwrap();
    library.main.copy().await;
    let before = library.main.contents();
    backup.assert_holds(&before);

    backup.date_last_snapshot(Utc::now() - TimeDelta::days(1));
    library.main.copy().await;
    // Deleted within the hour of clock skew before the snapshot: may come back too.
    let new = restored(backup.remote().await, &before, None).await;
    before.assert_restored_in(&new.contents, "once still");
}

#[tokio::test]
async fn a_dead_machine_is_restored_at_the_same_paths() {
    let (library, backup) = copied(110).await;
    let before = library.main.contents();
    let options = Options {
        data: library.main.data.clone(),
        ..Options::default()
    };
    let in_data = before
        .files
        .keys()
        .filter(|(save_point, _)| save_point.is_none())
        .count();

    // The system disk alone: what is in the save points stays there.
    fs::remove_dir_all(&library.main.data).unwrap();
    let report = restore(backup.remote().await, &options).await.unwrap();
    assert_eq!((report.restored, report.kept), (in_data, before.files.len() - in_data));
    before.assert_restored_as(&Contents::of(&library.main.data), "the system disk");

    // Everything.
    for entry in fs::read_dir(library.root.path()).unwrap() {
        fs::remove_dir_all(entry.unwrap().path()).unwrap();
    }
    let report = restore(backup.remote().await, &options).await.unwrap();
    assert_eq!((report.restored, report.kept), (before.files.len(), 0));
    let after = Contents::of(&library.main.data);
    before.assert_restored_as(&after, "the whole machine");
    assert_eq!(after.save_points, before.save_points);
}

#[tokio::test]
async fn a_folder_can_take_the_name_of_a_file() {
    let (library, backup) = copied(120).await;
    let path = library.series[0].folder.join("extras");
    write(&path, b"a file");
    library.main.copy().await;
    backup.date_last_snapshot(Utc::now() - TimeDelta::days(1));
    library.main.copy().await;
    let before = library.main.contents();
    fs::remove_file(&path).unwrap();
    write(&path.join("inside"), b"now a folder");
    library.main.copy().await;
    let after = library.main.contents();
    backup.assert_holds(&after);

    let new = restored(backup.remote().await, &before, None).await;
    before.assert_restored_as(&new.contents, "before the trade");
    backup.date_last_snapshot(Utc::now() - TimeDelta::hours(2));
    library.main.copy().await;
    let new = restored(backup.remote().await, &after, None).await;
    after.assert_restored_as(&new.contents, "after the trade");
}

#[tokio::test]
async fn a_file_can_take_the_name_of_a_folder() {
    let (library, backup) = copied(121).await;
    let path = library.series[0].folder.join("extras");
    write(&path.join("inside"), b"a folder");
    library.main.copy().await;
    backup.date_last_snapshot(Utc::now() - TimeDelta::days(1));
    library.main.copy().await;
    let before = library.main.contents();
    fs::remove_dir_all(&path).unwrap();
    write(&path, b"now a file");
    library.main.copy().await;
    let after = library.main.contents();
    backup.assert_holds(&after);

    let new = restored(backup.remote().await, &before, None).await;
    before.assert_restored_as(&new.contents, "before the trade");
    backup.date_last_snapshot(Utc::now() - TimeDelta::hours(2));
    library.main.copy().await;
    let new = restored(backup.remote().await, &after, None).await;
    after.assert_restored_as(&new.contents, "after the trade");
}

#[tokio::test]
async fn a_file_replaced_by_one_dated_before_it_comes_back_from_the_snapshot_that_had_it() {
    let (library, backup) = copied(122).await;
    let now = Utc::now();
    let path = library.series[0].folder.join("notes");
    write(&path, b"first");
    set_modified(&path, (now - TimeDelta::days(5)).into());
    backup.date_last_snapshot(now - TimeDelta::days(4));
    library.main.copy().await;
    backup.date_last_snapshot(now - TimeDelta::days(3));
    let before = library.main.contents();

    // As `cp -p` or an archive extracted leaves it.
    write(&path, b"second");
    set_modified(&path, (now - TimeDelta::days(9)).into());
    library.main.copy().await;

    let at = Some(now - TimeDelta::days(3));
    let new = restored(backup.remote().await, &before, at).await;
    before.assert_restored_in(&new.contents, "before the replacement");
}

#[tokio::test]
async fn a_file_replaced_by_one_dated_between_it_and_the_snapshot_comes_back_as_it_was() {
    let (library, backup) = copied(123).await;
    let now = Utc::now();
    let path = library.series[0].folder.join("notes");
    write(&path, b"first");
    set_modified(&path, (now - TimeDelta::days(5)).into());
    backup.date_last_snapshot(now - TimeDelta::days(4));
    library.main.copy().await;
    let before = library.main.contents();

    write(&path, b"second");
    set_modified(&path, (now - TimeDelta::days(1)).into());
    library.main.copy().await;
    let after = library.main.contents();
    backup.assert_holds(&after);

    let new = restored(backup.remote().await, &before, None).await;
    before.assert_restored_as(&new.contents, "before the replacement");
    backup.date_last_snapshot(now - TimeDelta::hours(2));
    library.main.copy().await;
    let new = restored(backup.remote().await, &after, None).await;
    after.assert_restored_as(&new.contents, "after the replacement");
}

async fn wait_for_the_copy(main: &Main) {
    for _ in 0..1000 {
        let status = main.status().await;
        if status["lastCompleteCopy"].is_string() && status["pendingChanges"] == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("not copied: {}", main.status().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn another_backup_server_gets_everything_from_the_running_task() {
    let library = Library::generate(130).await;
    let (first, second) = (Backup::start().await, Backup::start().await);
    let before = library.main.contents();
    let stop = Default::default();
    let task = tokio::spawn(sync::run(library.main.state.clone(), Clone::clone(&stop)));
    for backup in [&first, &second] {
        library.main.back_up_to(backup.settings()).await;
        wait_for_the_copy(&library.main).await;
        backup.assert_holds(&before);
        let new = restored(backup.remote().await, &before, None).await;
        before.assert_restored_as(&new.contents, "from the task");
    }
    stop.cancel();
    task.await.unwrap();
}

/// The backup program, killed when dropped.
struct Program(Child);

impl Program {
    /// Returns once it listens.
    fn serve(storage: &Path, address: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_manax-backup"))
            .env("MANAX_BACKUP_DIR", storage)
            .env("MANAX_BACKUP_LISTEN", address)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut console = BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(console.any(|line| line.unwrap().contains("listening")));
        // Read to its end: the program writes to it as it serves.
        std::thread::spawn(move || console.for_each(drop));
        Self(child)
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_program_killed_and_started_again_restores_from_its_commands() {
    let folder = tempfile::tempdir().unwrap();
    let storage = folder.path().join("storage");
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap().to_string();
    drop(free);

    let mut library = Library::generate(140).await;
    let program = Program::serve(&storage, &address);
    let identity = Identity::load_or_generate(&storage).unwrap();
    library.main.back_up_to(settings(&address, &identity)).await;
    let mut syncer = Syncer::new(library.main.state.clone());
    syncer.pass().await.unwrap();

    drop(program);
    library.add_odd_files();
    assert_eq!(syncer.pass().await, Err(BackupError::Unreachable));
    let _program = Program::serve(&storage, &address);
    syncer.pass().await.unwrap();
    let before = library.main.contents();

    for command in ["restore", "export"] {
        let new = folder.path().join(command);
        let mut program = Command::new(env!("CARGO_BIN_EXE_manax-backup"));
        program.env("MANAX_BACKUP_DIR", &storage).arg(command);
        if command == "restore" {
            program.env("MANAX_BACKUP_KEY", &identity.key);
            program.args(["--address", &address, "--fingerprint", &identity.fingerprint]);
        }
        program.arg("--data").arg(new.join("data"));
        for (id, path) in &before.save_points {
            // `OLD=NEW` ends OLD at its first `=`.
            if !path.contains('=') {
                program
                    .arg("--map")
                    .arg(format!("{path}={}", new.join(id.to_string()).display()));
            }
        }
        let output = tokio::task::spawn_blocking(move || program.output().unwrap())
            .await
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        before.assert_restored_as(&Contents::of(&new.join("data")), command);
    }
}
