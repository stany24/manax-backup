//! Sending back for a restore, `Range` honoured so that it resumes.

use std::io::{self, SeekFrom};
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use hyper::body::{Frame, SizeHint};
use manax_library::backup::{DeletedFileNameDto, FileNameDto, SnapshotNameDto};
use tokio::io::{AsyncRead, AsyncSeekExt, ReadBuf};

use super::{App, Refusal, allowed, blocking};

pub(super) async fn file(
    State(app): State<App>,
    Query(name): Query<FileNameDto>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let name = allowed(name)?;
    let path = blocking(move || app.store.held_file(&name)).await?;
    send(path, &headers).await
}

pub(super) async fn snapshot(
    State(app): State<App>,
    Query(name): Query<SnapshotNameDto>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let path = blocking(move || app.store.held_snapshot(name.taken)).await?;
    send(path, &headers).await
}

pub(super) async fn deleted(
    State(app): State<App>,
    Query(query): Query<DeletedFileNameDto>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let name = allowed(query.name())?;
    let path = blocking(move || Ok::<_, io::Error>(app.store.deleted_file(&name, query.deleted))).await?;
    send(path, &headers).await
}

async fn send(path: Option<PathBuf>, headers: &HeaderMap) -> Result<Response, Refusal> {
    let not_held = Refusal::Status(StatusCode::NOT_FOUND);
    let Some(path) = path else { return Err(not_held) };
    let mut file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Err(not_held),
        Err(error) => return Err(error.into()),
    };
    let size = file.metadata().await?.len();
    let asked = headers.get(header::RANGE).and_then(|value| value.to_str().ok());
    let (status, start, length) = match asked.and_then(|text| range(text, size)) {
        None => (StatusCode::OK, 0, size),
        Some(Some((start, end))) => (StatusCode::PARTIAL_CONTENT, start, end - start + 1),
        Some(None) => {
            let total = [(header::CONTENT_RANGE, format!("bytes */{size}"))];
            return Ok((StatusCode::RANGE_NOT_SATISFIABLE, total).into_response());
        }
    };
    file.seek(SeekFrom::Start(start)).await?;
    let mut response = Response::new(Body::new(FileBody { file, left: length }));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(header::CONTENT_LENGTH, length.into());
    if status == StatusCode::PARTIAL_CONTENT {
        let text = format!("bytes {start}-{}/{size}", start + length - 1);
        headers.insert(header::CONTENT_RANGE, text.parse().map_err(io::Error::other)?);
    }
    Ok(response)
}

/// The first and last byte asked of `size`. None for a header to ignore (not a single range of bytes), `Some(None)`
/// for a range the file does not reach.
fn range(text: &str, size: u64) -> Option<Option<(u64, u64)>> {
    let (first, last) = text.strip_prefix("bytes=")?.split_once('-')?;
    let number = |text: &str| text.parse::<u64>().ok();
    let (start, end) = match (first, last) {
        ("", last) => (size.saturating_sub(number(last)?), size.checked_sub(1)),
        (first, "") => (number(first)?, size.checked_sub(1)),
        (first, last) => {
            let (first, last) = (number(first)?, number(last)?);
            if last < first {
                return None;
            }
            (first, size.checked_sub(1).map(|end| end.min(last)))
        }
    };
    Some(end.filter(|end| start <= *end).map(|end| (start, end)))
}

/// The next `left` bytes of a file.
struct FileBody {
    file: tokio::fs::File,
    left: u64,
}

impl HttpBody for FileBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        if self.left == 0 {
            return Poll::Ready(None);
        }
        let mut bytes = vec![0; self.left.min(1 << 16) as usize];
        let mut buffer = ReadBuf::new(&mut bytes);
        ready!(Pin::new(&mut self.file).poll_read(context, &mut buffer))?;
        let read = buffer.filled().len();
        if read == 0 {
            return Poll::Ready(Some(Err(io::ErrorKind::UnexpectedEof.into())));
        }
        bytes.truncate(read);
        self.left -= read as u64;
        Poll::Ready(Some(Ok(Frame::data(bytes.into()))))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left)
    }
}

#[cfg(test)]
mod tests {
    use super::range;

    #[test]
    fn single_ranges_of_bytes() {
        assert_eq!(range("bytes=2-", 5), Some(Some((2, 4))));
        assert_eq!(range("bytes=1-2", 5), Some(Some((1, 2))));
        assert_eq!(range("bytes=1-99", 5), Some(Some((1, 4))));
        assert_eq!(range("bytes=-2", 5), Some(Some((3, 4))));
        assert_eq!(range("bytes=5-", 5), Some(None));
        assert_eq!(range("bytes=0-", 0), Some(None));
        assert_eq!(range("bytes=2-1", 5), None);
        assert_eq!(range("bytes=0-1,3-4", 5), None);
        assert_eq!(range("lines=1-2", 5), None);
    }
}
