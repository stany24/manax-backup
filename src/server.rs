//! The HTTPS listener. There is no plain one: a connection that does not speak TLS is dropped.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;

/// Open at once: one main server needs few.
const MAX_CONNECTIONS: usize = 64;
/// For the TLS handshake, then for the headers of each request.
const HEADER_TIMEOUT: Duration = Duration::from_secs(30);
/// From the stop signal, for the requests to finish. An interrupted send resumes.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

pub async fn serve(listener: TcpListener, tls: Arc<ServerConfig>, app: Router, shutdown: impl Future<Output = ()>) {
    let acceptor = TlsAcceptor::from(tls);
    let open = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let (closing, closed) = watch::channel(());
    let mut shutdown = pin!(shutdown);
    loop {
        let accept = async {
            let place = open
                .clone()
                .acquire_owned()
                .await
                .expect("the semaphore is never closed");
            (place, listener.accept().await)
        };
        let (place, accepted) = tokio::select! {
            accepted = accept => accepted,
            () = &mut shutdown => break,
        };
        let stream = match accepted {
            Ok((stream, _)) => stream,
            Err(error) => {
                // As when out of file descriptors: retrying at once would spin.
                tracing::warn!(%error, "cannot accept a connection");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let (acceptor, app, closed) = (acceptor.clone(), app.clone(), closed.clone());
        tokio::spawn(async move {
            let _place = place;
            connection(stream, acceptor, app, closed).await;
        });
    }
    drop(listener);
    drop(closed);
    let _ = closing.send(());
    if tokio::time::timeout(SHUTDOWN_TIMEOUT, closing.closed()).await.is_err() {
        tracing::warn!("requests still running at the shutdown timeout");
    }
}

async fn connection(stream: TcpStream, acceptor: TlsAcceptor, app: Router, mut closing: watch::Receiver<()>) {
    let handshake = tokio::time::timeout(HEADER_TIMEOUT, acceptor.accept(stream));
    let stream = tokio::select! {
        stream = handshake => stream,
        _ = closing.changed() => return,
    };
    let Ok(Ok(stream)) = stream else {
        tracing::debug!("TLS handshake failed");
        return;
    };
    let mut served = pin!(
        http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(HEADER_TIMEOUT)
            .serve_connection(TokioIo::new(stream), TowerToHyperService::new(app))
    );
    let result = tokio::select! {
        result = served.as_mut() => result,
        _ = closing.changed() => {
            served.as_mut().graceful_shutdown();
            served.await
        }
    };
    if let Err(error) = result {
        tracing::debug!(%error, "connection ended");
    }
}
