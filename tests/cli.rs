//! The program itself: its commands, what it prints and what it logs.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use manax_backup::client::Client;
use manax_backup::identity::Identity;
use manax_backup::store::Store;
use manax_library::backup::client::hex;
use manax_library::backup::{FileNameDto, HeldFileDto, SnapshotDto};
use manax_library::chrono::Utc;
use sha2::{Digest, Sha256};

fn command(storage: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_manax-backup"));
    command
        .env_remove("MANAX_BACKUP_KEY")
        .env("MANAX_BACKUP_DIR", storage)
        .env("MANAX_BACKUP_LISTEN", "127.0.0.1:0");
    command
}

fn run(storage: &Path, arguments: &[&str]) -> Output {
    command(storage).args(arguments).stdin(Stdio::null()).output().unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// A storage folder holding a database without save points.
fn copy(storage: &Path) {
    copy_with(storage, "");
}

/// A storage folder holding a database, its table of save points filled by `rows`.
fn copy_with(storage: &Path, rows: &str) {
    let store = Store::open(storage).unwrap();
    let database = storage.join("source.db");
    SqliteConnection::establish(database.to_str().unwrap())
        .unwrap()
        .batch_execute("CREATE TABLE save_points (id INTEGER PRIMARY KEY, path TEXT NOT NULL UNIQUE)")
        .unwrap();
    if !rows.is_empty() {
        SqliteConnection::establish(database.to_str().unwrap())
            .unwrap()
            .batch_execute(&format!("INSERT INTO save_points VALUES {rows}"))
            .unwrap();
    }
    let content = fs::read(&database).unwrap();
    let sha256 = hex(&Sha256::digest(&content));
    fs::write(store.partial(&sha256), &content).unwrap();
    let snapshot = SnapshotDto {
        taken: Utc::now(),
        size: content.len() as u64,
        sha256,
    };
    store.keep_snapshot(&snapshot).unwrap();
}

#[test]
fn help_and_mistakes_show_the_usage() {
    let storage = tempfile::tempdir().unwrap();
    let help = run(storage.path(), &["--help"]);
    assert!(help.status.success());
    assert!(text(&help.stdout).starts_with("usage:"));
    let unknown = run(storage.path(), &["delete"]);
    assert!(!unknown.status.success());
    assert!(text(&unknown.stderr).contains("unknown command: delete"));
    assert!(text(&unknown.stderr).contains("usage:"));
    let listen = command(storage.path())
        .env("MANAX_BACKUP_LISTEN", "nowhere")
        .output()
        .unwrap();
    assert!(!listen.status.success());
    assert!(text(&listen.stderr).contains("invalid configuration"));
    assert_eq!(fs::read_dir(storage.path()).unwrap().count(), 0);
}

#[test]
fn export_writes_the_data_folder_and_needs_a_copy() {
    let folder = tempfile::tempdir().unwrap();
    let (storage, data) = (folder.path().join("storage"), folder.path().join("data"));
    let arguments = ["export", "--data", data.to_str().unwrap()];

    let empty = run(&storage, &arguments);
    assert!(!empty.status.success());
    assert!(text(&empty.stderr).contains("holds no copy"));
    assert!(!storage.exists());

    copy(&storage);
    let exported = run(&storage, &arguments);
    assert!(exported.status.success(), "{}", text(&exported.stderr));
    assert!(text(&exported.stdout).contains("0 files written"));
    assert!(data.join("manax.db").is_file());

    let again = run(&storage, &arguments);
    assert!(!again.status.success());
    assert!(text(&again.stderr).contains("already holds a database"));
}

/// Serves until it listens, and returns what the console showed until then.
fn started(storage: &Path) -> String {
    let mut child = command(storage).stdout(Stdio::piped()).spawn().unwrap();
    let mut console = String::new();
    for line in BufReader::new(child.stdout.take().unwrap()).lines() {
        let line = line.unwrap();
        console += &line;
        console.push('\n');
        if line.contains("listening") {
            break;
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    console
}

#[test]
fn the_key_is_shown_once_and_never_logged() {
    let storage = tempfile::tempdir().unwrap();
    let first = started(storage.path());
    let key = fs::read_to_string(storage.path().join("key")).unwrap();
    assert!(first.contains(&format!("Key: {key}")), "{first}");
    assert!(first.contains("Certificate fingerprint: "), "{first}");
    let second = started(storage.path());
    assert!(second.contains("listening"), "{second}");
    assert!(!second.contains(&key), "{second}");

    let mut logs = String::new();
    for entry in fs::read_dir(storage.path().join("logs")).unwrap() {
        fs::File::open(entry.unwrap().path())
            .unwrap()
            .read_to_string(&mut logs)
            .unwrap();
    }
    assert!(logs.contains("certificate fingerprint"), "{logs}");
    assert!(!logs.contains(&key), "{logs}");
}

#[tokio::test(flavor = "multi_thread")]
async fn restore_reads_the_key_from_the_input() {
    let folder = tempfile::tempdir().unwrap();
    let (storage, data) = (folder.path().join("storage"), folder.path().join("data"));
    copy(&storage);
    let store = std::sync::Arc::new(Store::open(&storage).unwrap());
    let identity = Identity::load_or_generate(&storage).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let app = manax_backup::routes::router(store, &identity.key);
    tokio::spawn(manax_backup::server::serve(
        listener,
        identity.tls,
        app,
        std::future::pending(),
    ));

    let mut restore = command(&storage);
    restore.args(["restore", "--address", &address, "--fingerprint", &identity.fingerprint]);
    restore.arg("--data").arg(&data);
    let output = tokio::task::spawn_blocking(move || {
        let mut child = restore
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(child.stdin.take().unwrap(), "{}", identity.key).unwrap();
        child.wait_with_output().unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert!(data.join("manax.db").is_file());
}

#[test]
fn save_points_and_files_in_the_way_are_printed() {
    let folder = tempfile::tempdir().unwrap();
    let (storage, data) = (folder.path().join("storage"), folder.path().join("data"));
    let save = folder.path().join("save");
    copy_with(&storage, "(1, '/old')");
    let store = Store::open(&storage).unwrap();
    let sha256 = hex(&Sha256::digest(b"chapter"));
    fs::write(store.partial(&sha256), b"chapter").unwrap();
    let file = HeldFileDto {
        name: FileNameDto {
            save_point: Some(1),
            path: "1.cbz".into(),
        },
        size: 7,
        modified: Utc::now(),
        sha256,
    };
    store.keep_file(&file, None).unwrap();
    let map = format!("/old={}", save.display());
    let arguments = ["export", "--data", data.to_str().unwrap(), "--map", &map];

    fs::create_dir_all(&save).unwrap();
    fs::write(save.join("1.cbz"), b"mine").unwrap();
    let refused = run(&storage, &arguments);
    assert!(!refused.status.success());
    let errors = text(&refused.stderr);
    assert!(errors.contains(save.join("1.cbz").to_str().unwrap()), "{errors}");

    fs::remove_file(save.join("1.cbz")).unwrap();
    let exported = run(&storage, &arguments);
    assert!(exported.status.success(), "{}", text(&exported.stderr));
    let told = format!("Save point /old is in {}", save.display());
    assert!(text(&exported.stdout).contains(&told), "{}", text(&exported.stdout));
}

#[tokio::test]
async fn restore_reads_the_key_from_the_environment() {
    let folder = tempfile::tempdir().unwrap();
    let (storage, data) = (folder.path().join("storage"), folder.path().join("data"));
    copy(&storage);
    let store = std::sync::Arc::new(Store::open(&storage).unwrap());
    let identity = Identity::load_or_generate(&storage).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let app = manax_backup::routes::router(store, &identity.key);
    tokio::spawn(manax_backup::server::serve(
        listener,
        identity.tls,
        app,
        std::future::pending(),
    ));

    let mut restore = command(&storage);
    restore.env("MANAX_BACKUP_KEY", &identity.key).stdin(Stdio::null());
    restore.args(["restore", "--address", &address, "--fingerprint", &identity.fingerprint]);
    restore.arg("--data").arg(&data);
    let output = tokio::task::spawn_blocking(move || restore.output().unwrap())
        .await
        .unwrap();
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert!(data.join("manax.db").is_file());
}

#[cfg(unix)]
#[tokio::test]
async fn a_running_server_answers_purges_and_stops_on_a_signal() {
    for signal in ["TERM", "INT"] {
        let storage = tempfile::tempdir().unwrap();
        let expired = storage.path().join("deleted/20000101T000000.000000000Z");
        fs::create_dir_all(expired.join("data")).unwrap();
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = free.local_addr().unwrap().to_string();
        drop(free);

        let mut child = command(storage.path())
            .env("MANAX_BACKUP_LISTEN", &address)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        // Kept open to the end: the program writes to it while it stops.
        let mut console = BufReader::new(child.stdout.take().unwrap()).lines();
        assert!(console.any(|line| line.unwrap().contains("listening")));

        let key = fs::read_to_string(storage.path().join("key")).unwrap();
        let identity = Identity::load_or_generate(storage.path()).unwrap();
        let mut client = Client::connect(&address, &key, &identity.fingerprint).await.unwrap();
        client.inventory().await.unwrap();
        for _ in 0..500 {
            if !expired.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!expired.exists(), "not purged at the start");

        let sent = Command::new("kill")
            .args(["-s", signal, &child.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
        let rest: Vec<String> = console.map(Result::unwrap).collect();
        assert!(child.wait().unwrap().success(), "{signal}");
        assert!(rest.iter().any(|line| line.contains("shutting down")), "{rest:?}");
    }
}

#[test]
fn a_server_that_cannot_start_says_why() {
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("file");
    fs::write(&file, b"").unwrap();
    let unwritable = run(&file, &[]);
    assert!(!unwritable.status.success());
    assert!(text(&unwritable.stderr).contains("cannot write in"));

    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let busy = command(&folder.path().join("busy"))
        .env("MANAX_BACKUP_LISTEN", taken.local_addr().unwrap().to_string())
        .output()
        .unwrap();
    assert!(!busy.status.success());
    assert!(text(&busy.stdout).contains("cannot listen"));

    let storage = folder.path().join("emptied");
    fs::create_dir_all(&storage).unwrap();
    fs::write(storage.join("key"), b"").unwrap();
    let emptied = run(&storage, &[]);
    assert!(!emptied.status.success());
    assert!(text(&emptied.stdout).contains("cannot open the storage folder"));
}
