//! The protocol of the library's `backup` module. Every request is checked for the key, then the protocol version.

mod download;
mod upload;

use std::io;
use std::sync::Arc;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::{Json, Router};
use manax_library::backup::{
    DATABASE, DELETED, FILES, FileNameDto, INVENTORY, InventoryDto, PROTOCOL_VERSION, RESTORE, RETENTION,
    RestoreFileDto, RetentionDto, SnapshotNameDto, UPLOADS, UploadDto, VERSION_HEADER, is_sha256,
};
use sha2::{Digest, Sha256};

use crate::store::{Store, StoreError, is_allowed};

#[derive(Clone)]
struct App {
    store: Arc<Store>,
    /// SHA-256 of the key: comparing digests tells nothing of the key by its duration.
    key: [u8; 32],
}

pub fn router(store: Arc<Store>, key: &str) -> Router {
    let app = App {
        store,
        key: Sha256::digest(key).into(),
    };
    Router::new()
        .route(INVENTORY, get(inventory))
        .route(&format!("{UPLOADS}/{{sha256}}"), get(received))
        .route(FILES, get(download::file).put(upload::file).delete(remove))
        .route(DATABASE, get(download::snapshot).put(upload::snapshot))
        .route(RETENTION, put(retention))
        .route(RESTORE, get(restore))
        .route(DELETED, get(download::deleted))
        .layer(middleware::from_fn_with_state(app.clone(), guard))
        .with_state(app)
}

async fn guard(State(app): State<App>, request: Request, next: Next) -> Response {
    let headers: &HeaderMap = request.headers();
    let key = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if key.is_none_or(|key| <[u8; 32]>::from(Sha256::digest(key)) != app.key) {
        tracing::warn!("request refused: wrong key");
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let version = headers.get(VERSION_HEADER).and_then(|value| value.to_str().ok());
    if version != Some(PROTOCOL_VERSION.to_string().as_str()) {
        tracing::warn!("request refused: another protocol version");
        return StatusCode::UPGRADE_REQUIRED.into_response();
    }
    next.run(request).await
}

/// A request refused, or that failed.
enum Refusal {
    Status(StatusCode),
    Failed(StoreError),
}

impl From<StatusCode> for Refusal {
    fn from(status: StatusCode) -> Self {
        Self::Status(status)
    }
}

impl From<StoreError> for Refusal {
    fn from(error: StoreError) -> Self {
        Self::Failed(error)
    }
}

impl From<io::Error> for Refusal {
    fn from(error: io::Error) -> Self {
        Self::Failed(error.into())
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let error = match self {
            Self::Status(status) => return status.into_response(),
            Self::Failed(error) => error,
        };
        let status = match &error {
            StoreError::Io(error) => match error.kind() {
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => StatusCode::INSUFFICIENT_STORAGE,
                io::ErrorKind::InvalidFilename => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            },
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        tracing::error!(%error, "request failed");
        status.into_response()
    }
}

async fn blocking<T: Send + 'static, E: Into<StoreError> + Send + 'static>(
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, Refusal> {
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result.map_err(|error| Refusal::Failed(error.into())),
        Err(error) => Err(io::Error::other(error).into()),
    }
}

fn allowed(name: FileNameDto) -> Result<FileNameDto, Refusal> {
    if is_allowed(&name) {
        Ok(name)
    } else {
        Err(StatusCode::BAD_REQUEST.into())
    }
}

fn hash(sha256: &str) -> Result<(), Refusal> {
    if is_sha256(sha256) {
        Ok(())
    } else {
        Err(StatusCode::BAD_REQUEST.into())
    }
}

async fn inventory(State(app): State<App>) -> Result<Json<InventoryDto>, Refusal> {
    blocking(move || app.store.inventory()).await.map(Json)
}

async fn restore(
    State(app): State<App>,
    Query(snapshot): Query<SnapshotNameDto>,
) -> Result<Json<Vec<RestoreFileDto>>, Refusal> {
    blocking(move || app.store.files_at(snapshot.taken)).await.map(Json)
}

async fn received(State(app): State<App>, Path(sha256): Path<String>) -> Result<Json<UploadDto>, Refusal> {
    hash(&sha256)?;
    let received = blocking(move || app.store.received(&sha256)).await?;
    Ok(Json(UploadDto { received }))
}

async fn remove(State(app): State<App>, Query(name): Query<FileNameDto>) -> Result<StatusCode, Refusal> {
    let name = allowed(name)?;
    blocking(move || app.store.remove(&name)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn retention(
    State(app): State<App>,
    body: Result<Json<RetentionDto>, JsonRejection>,
) -> Result<StatusCode, Refusal> {
    // 422 says something else in this protocol.
    let Ok(Json(retention)) = body else {
        return Err(StatusCode::BAD_REQUEST.into());
    };
    blocking(move || app.store.set_retention(retention.days)).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_is_answered_by_what_caused_it() {
        for (kind, status) in [
            (io::ErrorKind::StorageFull, StatusCode::INSUFFICIENT_STORAGE),
            (io::ErrorKind::QuotaExceeded, StatusCode::INSUFFICIENT_STORAGE),
            (io::ErrorKind::InvalidFilename, StatusCode::BAD_REQUEST),
            (io::ErrorKind::PermissionDenied, StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            let answer = Refusal::from(io::Error::from(kind)).into_response();
            assert_eq!(answer.status(), status, "{kind:?}");
        }
    }
}
