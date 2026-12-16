//! The protocol against the router, and the listener over TLS.

use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::Router;
use axum::body::{Body, Bytes, HttpBody, to_bytes};
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use hyper::body::Frame;
use manax_backup::identity::{Identity, hex};
use manax_backup::store::Store;
use manax_backup::{routes, server};
use manax_library::backup::{InventoryDto, PROTOCOL_VERSION, VERSION_HEADER};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

const KEY: &str = "secret";
const DATE: &str = "2026-12-16T10:20:30.123456789Z";

struct Backup {
    folder: tempfile::TempDir,
    store: Arc<Store>,
    app: Router,
}

impl Backup {
    fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let storage = folder.path().join("storage");
        let store = Arc::new(Store::open(&storage).unwrap());
        let app = routes::router(store.clone(), KEY);
        Self { folder, store, app }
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
