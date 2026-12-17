//! The restoring machine's side of the library's `backup` protocol: the calls of a restore over the library's
//! connection. One connection, and no retry: a restore that stops is run again and resumes.

use std::time::Duration;

use axum::body::Body;
use hyper::Request;
use hyper::body::Bytes;
use manax_library::backup::client::{Connection, next_chunk, read_all, target};
use manax_library::backup::{INVENTORY, InventoryDto, RESTORE, RestoreFileDto, SnapshotNameDto};
use tokio::io::{AsyncWrite, AsyncWriteExt};

pub use manax_library::backup::client::ClientError;

/// For an answer to start: listing what to restore hashes what was deleted.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(30 * 60);
/// Between two pieces of an answer.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Some 250 bytes a file held.
const ANSWER_LIMIT: usize = 256 * 1024 * 1024;

fn unreadable(error: serde_json::Error) -> ClientError {
    ClientError::local(format!("unreadable answer of the backup server: {error}"))
}

pub struct Client {
    connection: Connection<Body>,
}

impl Client {
    /// `address` is `host:port`; `fingerprint` is taken with or without colons, in either case.
    pub async fn connect(address: &str, key: &str, fingerprint: &str) -> Result<Self, ClientError> {
        Ok(Self {
            connection: Connection::connect(address, key, fingerprint).await?,
        })
    }

    async fn get(&mut self, target: &str, offset: u64) -> Result<hyper::Response<hyper::body::Incoming>, ClientError> {
        let mut request = Request::get(target);
        if offset > 0 {
            request = request.header(hyper::header::RANGE, format!("bytes={offset}-"));
        }
        self.connection.send(request, Body::empty(), ANSWER_TIMEOUT).await
    }

    async fn answer(&mut self, target: &str) -> Result<Bytes, ClientError> {
        let response = self.get(target, 0).await?;
        tokio::time::timeout(
            ANSWER_TIMEOUT,
            read_all(response.into_body(), ANSWER_LIMIT, IDLE_TIMEOUT),
        )
        .await
        .map_err(|_| ClientError::local("no answer in time"))?
    }

    pub async fn inventory(&mut self) -> Result<InventoryDto, ClientError> {
        serde_json::from_slice(&self.answer(INVENTORY).await?).map_err(unreadable)
    }

    pub async fn files_at(&mut self, snapshot: &SnapshotNameDto) -> Result<Vec<RestoreFileDto>, ClientError> {
        let target = target(RESTORE, snapshot)?;
        serde_json::from_slice(&self.answer(&target).await?).map_err(unreadable)
    }

    /// Writes what `target` (a route with its query, see the library's `target`) answers into `into`, from `offset`.
    pub async fn download(
        &mut self,
        target: &str,
        offset: u64,
        into: &mut (impl AsyncWrite + Unpin),
    ) -> Result<(), ClientError> {
        let response = self.get(target, offset).await?;
        if offset > 0 && response.status() != hyper::StatusCode::PARTIAL_CONTENT {
            return Err(ClientError::local("the range asked was ignored"));
        }
        let mut body = response.into_body();
        while let Some(data) = next_chunk(&mut body, IDLE_TIMEOUT).await? {
            into.write_all(&data)
                .await
                .map_err(|error| ClientError::local(format!("cannot write what is received: {error}")))?;
        }
        Ok(())
    }
}
