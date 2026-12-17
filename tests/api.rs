//! The protocol against the router, and the listener over TLS.

use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, HttpBody, to_bytes};
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use hyper::body::Frame;
use manax_backup::client::Client;
use manax_backup::identity::Identity;
use manax_backup::store::Store;
use manax_backup::{routes, server};
use manax_library::backup::client::hex;
use manax_library::backup::{InventoryDto, PROTOCOL_VERSION, VERSION_HEADER};
use manax_library::chrono::{DateTime, TimeDelta, Utc};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

const KEY: &str = "secret";
const DATE: &str = "2026-12-16T10:20:30.123456789Z";

struct Backup {
    folder: tempfile::TempDir,
    store: Arc<Store>,
    app: Router,
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl Backup {
    fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let storage = folder.path().join("storage");
        let now = Arc::new(Mutex::new(date(DATE)));
        let clock = now.clone();
        let store = Arc::new(Store::open_with_clock(&storage, Box::new(move || *clock.lock().unwrap())).unwrap());
        let app = routes::router(store.clone(), KEY);
        Self {
            folder,
            store,
            app,
            now,
        }
    }

    fn advance(&self, time: TimeDelta) {
        *self.now.lock().unwrap() += time;
    }

    /// What is in `deleted`, oldest first: the path under its date, and the content.
    fn deleted(&self) -> Vec<(String, Vec<u8>)> {
        fn walk(folder: &Path, found: &mut Vec<std::path::PathBuf>) {
            for entry in fs::read_dir(folder).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, found);
                } else {
                    found.push(path);
                }
            }
        }
        let root = self.folder.path().join("storage/deleted");
        let mut found = Vec::new();
        walk(&root, &mut found);
        found.sort();
        found
            .into_iter()
            .map(|path| {
                let mut parts = path.strip_prefix(&root).unwrap().components();
                parts.next();
                (parts.as_path().to_str().unwrap().to_owned(), fs::read(&path).unwrap())
            })
            .collect()
    }

    async fn delete(&self, save_point: Option<i64>, path: &str) {
        let uri = format!("/files?{}", name_query(save_point, path));
        let status = self.call(Method::DELETE, &uri, Body::empty()).await.0;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }

    async fn snapshot(&self, taken: &str) {
        let content = taken.as_bytes();
        let uri = format!(
            "/database?taken={taken}&size={}&sha256={}&offset=0",
            content.len(),
            sha256(content)
        );
        let status = self.call(Method::PUT, &uri, Body::from(taken.to_owned())).await.0;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }

    /// The dates of the snapshots held, which must be those on disk.
    async fn snapshots(&self) -> Vec<String> {
        let snapshots = self.inventory().await.snapshots;
        let on_disk = fs::read_dir(self.folder.path().join("storage/snapshots")).unwrap();
        assert_eq!(on_disk.count(), snapshots.len());
        snapshots
            .iter()
            .map(|snapshot| snapshot.taken.format("%m-%d %H:%M").to_string())
            .collect()
    }

    fn on_disk(&self, path: &str) -> Option<Vec<u8>> {
        fs::read(self.folder.path().join("storage").join(path)).ok()
    }

    async fn call(&self, method: Method, uri: &str, body: Body) -> (StatusCode, HeaderMap, Vec<u8>) {
        self.send(request(method, uri).body(body).unwrap()).await
    }

    async fn send(&self, request: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
        let response = self.app.clone().oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let bytes = to_bytes(body, usize::MAX).await.unwrap().to_vec();
        (parts.status, parts.headers, bytes)
    }

    async fn put(&self, save_point: Option<i64>, path: &str, content: &[u8], offset: usize) -> StatusCode {
        let uri = file_uri(save_point, path, content, offset);
        let body = Body::from(content[offset..].to_vec());
        self.call(Method::PUT, &uri, body).await.0
    }

    async fn inventory(&self) -> InventoryDto {
        let (status, _, body) = self.call(Method::GET, "/inventory", Body::empty()).await;
        assert_eq!(status, StatusCode::OK);
        serde_json::from_slice(&body).unwrap()
    }

    async fn received(&self, content: &[u8]) -> String {
        let uri = format!("/uploads/{}", sha256(content));
        String::from_utf8(self.call(Method::GET, &uri, Body::empty()).await.2).unwrap()
    }
}

fn date(text: &str) -> DateTime<Utc> {
    manax_library::dto::date::parse(text).unwrap()
}

fn request(method: Method, uri: &str) -> axum::http::request::Builder {
    Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .header(VERSION_HEADER, PROTOCOL_VERSION.to_string())
}

fn sha256(content: &[u8]) -> String {
    hex(&Sha256::digest(content))
}

fn name_query(save_point: Option<i64>, path: &str) -> String {
    let path: String = path.bytes().map(|byte| format!("%{byte:02X}")).collect();
    match save_point {
        Some(id) => format!("savePoint={id}&path={path}"),
        None => format!("path={path}"),
    }
}

fn file_uri(save_point: Option<i64>, path: &str, content: &[u8], offset: usize) -> String {
    format!(
        "/files?{}&size={}&modified={DATE}&sha256={}&offset={offset}",
        name_query(save_point, path),
        content.len(),
        sha256(content)
    )
}

/// A body whose connection breaks after its chunks.
struct Broken(VecDeque<Bytes>);

impl HttpBody for Broken {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        Poll::Ready(Some(match self.0.pop_front() {
            Some(chunk) => Ok(Frame::data(chunk)),
            None => Err(io::ErrorKind::ConnectionReset.into()),
        }))
    }
}

#[tokio::test]
async fn a_wrong_or_missing_key_and_another_version_are_refused() {
    let backup = Backup::new();
    let version = PROTOCOL_VERSION.to_string();
    for (key, version, status) in [
        (None, Some(version.as_str()), StatusCode::UNAUTHORIZED),
        (Some("Bearer wrong"), Some(version.as_str()), StatusCode::UNAUTHORIZED),
        (Some(KEY), Some(version.as_str()), StatusCode::UNAUTHORIZED),
        (Some("Bearer secret"), None, StatusCode::UPGRADE_REQUIRED),
        (Some("Bearer secret"), Some("999"), StatusCode::UPGRADE_REQUIRED),
    ] {
        let uri = file_uri(None, "a", b"x", 0);
        for (method, uri) in [
            (Method::GET, "/inventory"),
            (Method::PUT, &uri),
            (Method::GET, "/nowhere"),
        ] {
            let mut request = Request::builder().method(method).uri(uri);
            if let Some(key) = key {
                request = request.header(header::AUTHORIZATION, key);
            }
            if let Some(version) = version {
                request = request.header(VERSION_HEADER, version);
            }
            let answer = backup.send(request.body(Body::from("x")).unwrap()).await;
            assert_eq!(answer.0, status, "{key:?} {version:?} {uri}");
        }
    }
    assert_eq!(backup.inventory().await, InventoryDto::default());
    assert_eq!(backup.received(b"x").await, r#"{"received":0}"#);
}

#[tokio::test]
async fn a_path_that_escapes_is_refused() {
    let backup = Backup::new();
    for (save_point, path) in [
        (None, "../../escaped"),
        (Some(1), "a/../../../escaped"),
        (None, "/etc/escaped"),
        (None, "a//escaped"),
        (Some(-1), "escaped"),
    ] {
        assert_eq!(
            backup.put(save_point, path, b"x", 0).await,
            StatusCode::BAD_REQUEST,
            "{path}"
        );
        let uri = format!("/files?{}", name_query(save_point, path));
        for method in [Method::GET, Method::DELETE] {
            let status = backup.call(method, &uri, Body::empty()).await.0;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        }
    }
    let uri = "/uploads/..%2F..%2Fkey";
    assert_eq!(
        backup.call(Method::GET, uri, Body::empty()).await.0,
        StatusCode::BAD_REQUEST
    );
    let entries: Vec<_> = fs::read_dir(backup.folder.path()).unwrap().collect();
    assert_eq!(entries.len(), 1);
    assert!(!Path::new("/etc/escaped").exists());
}

#[tokio::test]
async fn an_interrupted_send_leaves_the_old_file_and_resumes() {
    let backup = Backup::new();
    assert_eq!(
        backup.put(Some(2), "Serie/1.cbz", b"old", 0).await,
        StatusCode::NO_CONTENT
    );
    let new = b"new content";
    let uri = file_uri(Some(2), "Serie/1.cbz", new, 0);
    let broken = Body::new(Broken([Bytes::from_static(b"new ")].into()));
    assert_eq!(backup.call(Method::PUT, &uri, broken).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(backup.on_disk("files/2/Serie/1.cbz").unwrap(), b"old");
    assert_eq!(backup.inventory().await.files[0].sha256, sha256(b"old"));
    assert_eq!(backup.received(new).await, r#"{"received":4}"#);
    // A body that ends early without an error keeps its bytes too.
    let uri = file_uri(Some(2), "Serie/1.cbz", new, 4);
    assert_eq!(
        backup.call(Method::PUT, &uri, Body::from("con")).await.0,
        StatusCode::BAD_REQUEST
    );

    assert_eq!(backup.put(Some(2), "Serie/1.cbz", new, 4).await, StatusCode::CONFLICT);
    assert_eq!(backup.put(Some(2), "Serie/1.cbz", new, 7).await, StatusCode::NO_CONTENT);
    assert_eq!(backup.on_disk("files/2/Serie/1.cbz").unwrap(), new);
    assert_eq!(backup.received(new).await, r#"{"received":0}"#);
}

/// A body that goes silent after its first chunk, its connection still open.
struct Silent(Option<Bytes>);

impl HttpBody for Silent {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        match self.0.take() {
            Some(chunk) => Poll::Ready(Some(Ok(Frame::data(chunk)))),
            None => Poll::Pending,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_silent_send_is_given_up_and_resumes() {
    let backup = Backup::new();
    let content = b"new content";
    let uri = file_uri(None, "a", content, 0);
    let silent = Body::new(Silent(Some(Bytes::from_static(b"new "))));
    assert_eq!(backup.call(Method::PUT, &uri, silent).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(backup.received(content).await, r#"{"received":4}"#);
    assert_eq!(backup.put(None, "a", content, 4).await, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn content_that_does_not_match_is_dropped() {
    let backup = Backup::new();
    let uri = file_uri(None, "settings.json", b"right", 0);
    for body in ["wrong", "too long"] {
        let status = backup.call(Method::PUT, &uri, Body::from(body)).await.0;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(backup.received(b"right").await, r#"{"received":0}"#);
    }
    assert_eq!(backup.on_disk("files/data/settings.json"), None);
}

#[tokio::test]
async fn a_hash_is_sent_by_one_request_at_a_time() {
    let backup = Backup::new();
    let held = backup.store.claim(&sha256(b"x")).unwrap();
    assert_eq!(backup.put(None, "a", b"x", 0).await, StatusCode::CONFLICT);
    drop(held);
    assert_eq!(backup.put(None, "a", b"x", 0).await, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn files_are_listed_fetched_by_range_and_removed() {
    let backup = Backup::new();
    assert_eq!(
        backup.put(Some(1), "Été/1.cbz", b"chapter", 0).await,
        StatusCode::NO_CONTENT
    );
    assert_eq!(backup.put(None, "persons/4", b"", 0).await, StatusCode::NO_CONTENT);
    let inventory = backup.inventory().await;
    let listed: Vec<_> = inventory
        .files
        .iter()
        .map(|file| (file.name.save_point, file.name.path.as_str(), file.size))
        .collect();
    assert_eq!(listed, [(None, "persons/4", 0), (Some(1), "Été/1.cbz", 7)]);
    assert_eq!(serde_json::to_value(&inventory).unwrap()["files"][1]["modified"], DATE);

    let uri = format!("/files?{}", name_query(Some(1), "Été/1.cbz"));
    let (status, _, body) = backup.call(Method::GET, &uri, Body::empty()).await;
    assert_eq!((status, body.as_slice()), (StatusCode::OK, b"chapter".as_slice()));
    let ranged = request(Method::GET, &uri)
        .header(header::RANGE, "bytes=4-")
        .body(Body::empty())
        .unwrap();
    let (status, headers, body) = backup.send(ranged).await;
    assert_eq!(
        (status, body.as_slice()),
        (StatusCode::PARTIAL_CONTENT, b"ter".as_slice())
    );
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 4-6/7");

    for _ in 0..2 {
        assert_eq!(
            backup.call(Method::DELETE, &uri, Body::empty()).await.0,
            StatusCode::NO_CONTENT
        );
    }
    assert_eq!(
        backup.call(Method::GET, &uri, Body::empty()).await.0,
        StatusCode::NOT_FOUND
    );
    assert!(!backup.folder.path().join("storage/files/1/Été").exists());
    assert!(backup.folder.path().join("storage/files/1").exists());
    assert_eq!(backup.inventory().await.files.len(), 1);
}

#[tokio::test]
async fn database_snapshots_and_retention_are_kept() {
    let backup = Backup::new();
    for (taken, content) in [("2026-12-15T00:00:00Z", "first"), (DATE, "second")] {
        let uri = format!(
            "/database?taken={taken}&size={}&sha256={}&offset=0",
            content.len(),
            sha256(content.as_bytes())
        );
        assert_eq!(
            backup.call(Method::PUT, &uri, Body::from(content)).await.0,
            StatusCode::NO_CONTENT
        );
    }
    let sizes: Vec<_> = backup
        .inventory()
        .await
        .snapshots
        .iter()
        .map(|snapshot| snapshot.size)
        .collect();
    assert_eq!(sizes, [6, 5]);
    let uri = format!("/database?taken={DATE}");
    assert_eq!(backup.call(Method::GET, &uri, Body::empty()).await.2, b"second");
    let missing = "/database?taken=2000-01-01T00:00:00Z";
    assert_eq!(
        backup.call(Method::GET, missing, Body::empty()).await.0,
        StatusCode::NOT_FOUND
    );

    let retention = request(Method::PUT, "/retention")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"days":7}"#))
        .unwrap();
    assert_eq!(backup.send(retention).await.0, StatusCode::NO_CONTENT);
    assert_eq!(backup.store.retention().unwrap(), Some(7));
}

#[tokio::test]
async fn what_is_replaced_or_deleted_is_kept_under_its_date() {
    let backup = Backup::new();
    backup.put(Some(1), "Serie/1.cbz", b"first", 0).await;
    backup.put(Some(1), "Serie/1.cbz", b"first", 0).await;
    assert_eq!(backup.deleted(), []);
    // Twice at the same time: neither takes the place of the other.
    backup.put(Some(1), "Serie/1.cbz", b"second", 0).await;
    backup.delete(Some(1), "Serie/1.cbz").await;
    backup.put(None, "settings.json", b"old", 0).await;
    backup.delete(None, "settings.json").await;

    let kept = |path: &str, content: &str| (path.to_owned(), content.as_bytes().to_vec());
    assert_eq!(
        backup.deleted(),
        [
            kept("1/Serie/1.cbz", "first"),
            kept("1/Serie/1.cbz", "second"),
            kept("data/settings.json", "old"),
        ]
    );
    let first = backup
        .folder
        .path()
        .join("storage/deleted/20261216T102030.123456789Z/1/Serie/1.cbz");
    let modified: DateTime<Utc> = fs::metadata(first).unwrap().modified().unwrap().into();
    assert_eq!(modified, date(DATE));
    assert!(backup.inventory().await.files.is_empty());
}

#[tokio::test]
async fn deleted_files_are_purged_after_the_retention() {
    for days in [None, Some(7)] {
        let backup = Backup::new();
        if let Some(days) = days {
            backup.store.set_retention(days).unwrap();
        }
        backup.put(None, "a", b"a", 0).await;
        backup.delete(None, "a").await;
        backup.put(None, "kept", b"kept", 0).await;

        backup.advance(TimeDelta::days(days.unwrap_or(30).into()));
        backup.store.purge().unwrap();
        assert_eq!(backup.deleted().len(), 1, "{days:?}");
        backup.advance(TimeDelta::seconds(1));
        backup.store.purge().unwrap();
        assert_eq!(backup.deleted(), [], "{days:?}");
        assert_eq!(backup.on_disk("files/data/kept").unwrap(), b"kept");
    }
}

#[tokio::test]
async fn snapshots_are_thinned_to_one_a_day_and_the_newest_is_never_purged() {
    let backup = Backup::new();
    for taken in [
        "2026-11-01T12:00:00Z",
        "2026-12-14T08:00:00Z",
        "2026-12-14T09:00:00Z",
        "2026-12-15T09:00:00Z",
        "2026-12-15T11:00:00Z",
        "2026-12-16T09:00:00Z",
        "2026-12-16T10:00:00Z",
    ] {
        backup.snapshot(taken).await;
    }
    backup.store.purge().unwrap();
    assert_eq!(
        backup.snapshots().await,
        ["12-16 10:00", "12-16 09:00", "12-15 11:00", "12-14 09:00"]
    );

    backup.advance(TimeDelta::days(1));
    backup.store.purge().unwrap();
    assert_eq!(backup.snapshots().await, ["12-16 10:00", "12-15 11:00", "12-14 09:00"]);

    backup.advance(TimeDelta::days(90));
    backup.store.purge().unwrap();
    assert_eq!(backup.snapshots().await, ["12-16 10:00"]);
}

#[tokio::test]
async fn served_over_tls_only() {
    let backup = Backup::new();
    let identity = Identity::load_or_generate(backup.folder.path()).unwrap();
    let certificate = fs::read(backup.folder.path().join("cert.pem")).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(server::serve(listener, identity.tls, backup.app.clone(), async {
        let _ = stopped.await;
    }));

    let client = reqwest::Client::builder()
        .tls_certs_only([reqwest::Certificate::from_pem(&certificate).unwrap()])
        .resolve("manax-backup", ([127, 0, 0, 1], port).into())
        .build()
        .unwrap();
    let response = client
        .get(format!("https://manax-backup:{port}/inventory"))
        .bearer_auth(KEY)
        .header(VERSION_HEADER, PROTOCOL_VERSION.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let plain = client.get(format!("http://127.0.0.1:{port}/inventory")).send().await;
    assert!(plain.is_err());

    drop(client);
    stop.send(()).unwrap();
    serving.await.unwrap();
}

#[tokio::test]
async fn what_is_deleted_is_fetched_by_its_date_alone() {
    let backup = Backup::new();
    backup.put(Some(1), "1.cbz", b"gone", 0).await;
    backup.delete(Some(1), "1.cbz").await;
    let fetch = async |path: &str, deleted: &str| {
        let uri = format!("/deleted?{}&deleted={deleted}", name_query(Some(1), path));
        backup.call(Method::GET, &uri, Body::empty()).await
    };
    let (status, _, body) = fetch("1.cbz", DATE).await;
    assert_eq!((status, body.as_slice()), (StatusCode::OK, b"gone".as_slice()));
    assert_eq!(fetch("1.cbz", "2000-01-01T00:00:00Z").await.0, StatusCode::NOT_FOUND);
    assert_eq!(fetch("../../../key", DATE).await.0, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn what_is_not_valid_is_refused() {
    let backup = Backup::new();
    let good = sha256(b"x");
    for hash in [good.to_uppercase(), "abc".to_owned()] {
        let uri = format!("/files?path=a&size=1&modified={DATE}&sha256={hash}&offset=0");
        let status = backup.call(Method::PUT, &uri, Body::from("x")).await.0;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{hash}");
    }
    let retention = request(Method::PUT, "/retention")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"days":-1}"#))
        .unwrap();
    assert_eq!(backup.send(retention).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(backup.store.retention().unwrap(), None);
    // A part longer than the file system takes.
    let long = "a".repeat(300);
    assert_eq!(backup.put(None, &long, b"x", 0).await, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_range_the_file_does_not_reach_is_told() {
    let backup = Backup::new();
    backup.snapshot(DATE).await;
    let uri = format!("/database?taken={DATE}");
    let ranged = request(Method::GET, &uri)
        .header(header::RANGE, "bytes=999-")
        .body(Body::empty())
        .unwrap();
    let (status, headers, _) = backup.send(ranged).await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(headers[header::CONTENT_RANGE], format!("bytes */{}", DATE.len()));
}

#[tokio::test]
async fn a_file_the_index_missed_is_set_aside_when_sent_again() {
    let backup = Backup::new();
    // As a stop between the file and its row leaves it.
    fs::create_dir_all(backup.folder.path().join("storage/files/data")).unwrap();
    fs::write(backup.folder.path().join("storage/files/data/a"), b"unindexed").unwrap();
    assert_eq!(backup.put(None, "a", b"new", 0).await, StatusCode::NO_CONTENT);
    assert_eq!(backup.deleted(), [("data/a".to_owned(), b"unindexed".to_vec())]);
    assert_eq!(backup.on_disk("files/data/a").unwrap(), b"new");
}

#[tokio::test]
async fn what_is_missing_on_disk_does_not_stop_a_delete_or_a_purge() {
    let backup = Backup::new();
    backup.put(None, "a", b"a", 0).await;
    fs::remove_file(backup.folder.path().join("storage/files/data/a")).unwrap();
    let uri = format!("/files?{}", name_query(None, "a"));
    assert_eq!(
        backup.call(Method::GET, &uri, Body::empty()).await.0,
        StatusCode::NOT_FOUND
    );
    backup.delete(None, "a").await;
    assert_eq!(backup.deleted(), []);

    backup.snapshot("2026-11-01T12:00:00Z").await;
    backup.snapshot(DATE).await;
    fs::remove_file(
        backup
            .folder
            .path()
            .join("storage/snapshots/20261101T120000.000000000Z.db"),
    )
    .unwrap();
    backup.store.purge().unwrap();
    assert_eq!(backup.snapshots().await, ["12-16 10:20"]);
}

#[tokio::test]
async fn the_copy_is_kept_across_a_restart() {
    let backup = Backup::new();
    backup.put(Some(1), "a", b"a", 0).await;
    backup.snapshot(DATE).await;
    backup.store.set_retention(7).unwrap();
    let held = backup.store.inventory().unwrap();
    let reopened = Store::open(&backup.folder.path().join("storage")).unwrap();
    assert_eq!(reopened.inventory().unwrap(), held);
    assert_eq!(reopened.retention().unwrap(), Some(7));
}

#[tokio::test]
async fn a_stop_does_not_wait_for_idle_connections() {
    let backup = Backup::new();
    let identity = Identity::load_or_generate(backup.folder.path()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(server::serve(listener, identity.tls, backup.app.clone(), async {
        let _ = stopped.await;
    }));
    // One that never shakes hands, and one between two requests.
    let silent = tokio::net::TcpStream::connect(&address).await.unwrap();
    let fingerprint: Vec<String> = identity
        .fingerprint
        .to_uppercase()
        .as_bytes()
        .chunks(2)
        .map(|pair| String::from_utf8(pair.to_vec()).unwrap())
        .collect();
    let mut client = Client::connect(&address, KEY, &fingerprint.join(":")).await.unwrap();
    client.inventory().await.unwrap();

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), serving)
        .await
        .unwrap()
        .unwrap();
    drop(silent);
}

#[tokio::test]
async fn connections_past_the_limit_wait_for_a_place() {
    let backup = Backup::new();
    let identity = Identity::load_or_generate(backup.folder.path()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(server::serve(
        listener,
        identity.tls,
        backup.app.clone(),
        std::future::pending(),
    ));
    let mut silent = Vec::new();
    for _ in 0..64 {
        silent.push(tokio::net::TcpStream::connect(&address).await.unwrap());
    }
    let mut waiting = std::pin::pin!(Client::connect(&address, KEY, &identity.fingerprint));
    let early = tokio::time::timeout(Duration::from_millis(500), waiting.as_mut()).await;
    assert!(early.is_err(), "a 65th connection was served");

    drop(silent);
    let mut client = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();
    client.inventory().await.unwrap();
}
