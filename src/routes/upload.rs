//! Receiving: the bytes join those of the same hash already held, and take the place of the file once they are all
//! there and match it. An interrupted send leaves what it got, and the file as it was.

use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, HttpBody};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use manax_library::backup::{HeldFileDto, SendFileDto, SendSnapshotDto, SnapshotDto};
use manax_library::logging::LogName;
use tokio::io::AsyncWriteExt;

use super::{App, Refusal, allowed, blocking, hash};
use crate::store::{Sending, Store, StoreError};

/// A body silent for this long is given up, so that its send can be resumed.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) async fn file(
    State(app): State<App>,
    Query(query): Query<SendFileDto>,
    body: Body,
) -> Result<StatusCode, Refusal> {
    let file = HeldFileDto {
        name: allowed(query.name())?,
        size: query.size,
        modified: query.modified,
        sha256: query.sha256,
    };
    let changed = query.changed;
    let path = LogName::path(file.name.path.clone());
    receive(
        app.store,
        file.sha256.clone(),
        file.size,
        query.offset,
        body,
        move |store| store.keep_file(&file, changed),
    )
    .await?;
    tracing::info!(%path, "file received");
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn snapshot(
    State(app): State<App>,
    Query(query): Query<SendSnapshotDto>,
    body: Body,
) -> Result<StatusCode, Refusal> {
    let snapshot = SnapshotDto {
        taken: query.taken,
        size: query.size,
        sha256: query.sha256,
    };
    let taken = snapshot.taken;
    receive(
        app.store,
        snapshot.sha256.clone(),
        snapshot.size,
        query.offset,
        body,
        move |store| store.keep_snapshot(&snapshot),
    )
    .await?;
    tracing::info!(%taken, "database snapshot received");
    Ok(StatusCode::NO_CONTENT)
}

async fn receive(
    store: Arc<Store>,
    sha256: String,
    size: u64,
    offset: u64,
    body: Body,
    keep: impl FnOnce(&Store) -> Result<(), StoreError> + Send + 'static,
) -> Result<(), Refusal> {
    hash(&sha256)?;
    let sending: Sending = store.claim(&sha256).ok_or(Refusal::Status(StatusCode::CONFLICT))?;
    if offset != store.received(&sha256)? {
        return Err(StatusCode::CONFLICT.into());
    }
    append(&store, &sha256, size, offset, body).await?;
    blocking(move || {
        // Held to the end, also when the request is dropped.
        let _sending = sending;
        if !store.verify(&sha256)? {
            std::fs::remove_file(store.partial(&sha256))?;
            return Ok(false);
        }
        keep(&store).map(|()| true)
    })
    .await?
    .then_some(())
    .ok_or(Refusal::Status(StatusCode::UNPROCESSABLE_ENTITY))
}

/// Writes the body after the `offset` bytes held, until `size` are.
async fn append(store: &Store, sha256: &str, size: u64, offset: u64, mut body: Body) -> Result<(), Refusal> {
    let partial = store.partial(sha256);
    let mut file = tokio::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(&partial)
        .await?;
    let mut held = offset;
    loop {
        let frame = tokio::time::timeout(IDLE_TIMEOUT, poll_fn(|context| Pin::new(&mut body).poll_frame(context)));
        let data = match frame.await {
            Ok(None) => break,
            Ok(Some(Ok(frame))) => match frame.into_data() {
                Ok(data) => data,
                Err(_) => continue,
            },
            Ok(Some(Err(_))) | Err(_) => return Err(StatusCode::BAD_REQUEST.into()),
        };
        held += data.len() as u64;
        if held > size {
            break;
        }
        file.write_all(&data).await?;
        file.flush().await?;
    }
    if held > size {
        drop(file);
        tokio::fs::remove_file(&partial).await?;
        return Err(StatusCode::UNPROCESSABLE_ENTITY.into());
    }
    // Ended early: what came is kept.
    if held < size {
        return Err(StatusCode::BAD_REQUEST.into());
    }
    Ok(())
}
