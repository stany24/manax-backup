use std::process::ExitCode;
use std::sync::Arc;

use manax_backup::config::Config;
use manax_backup::identity::Identity;
use manax_backup::store::Store;
use manax_backup::{logging, routes, server};

#[tokio::main]
async fn main() -> ExitCode {
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("invalid configuration: {error}");
            return ExitCode::FAILURE;
        }
    };
    let storage = &config.storage;
    if let Err(error) = std::fs::create_dir_all(storage).and_then(|()| logging::init(storage)) {
        eprintln!("cannot write in {}: {error}", storage.display());
        return ExitCode::FAILURE;
    }
    let (store, identity) =
        match Store::open(storage).and_then(|store| Ok((store, Identity::load_or_generate(storage)?))) {
            Ok(opened) => opened,
            Err(error) => {
                tracing::error!(%error, "cannot open the storage folder");
                return ExitCode::FAILURE;
            }
        };
    if identity.generated {
        // To the console alone: the key has no place in the log files.
        println!(
            "Key: {}\nCertificate fingerprint: {}",
            identity.key, identity.fingerprint
        );
    }
    tracing::info!("certificate fingerprint: {}", identity.fingerprint);

    let listener = match tokio::net::TcpListener::bind(config.listen).await {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!(%error, listen = %config.listen, "cannot listen");
            return ExitCode::FAILURE;
        }
    };
    tracing::info!(listen = %config.listen, "listening");
    let app = routes::router(Arc::new(store), &identity.key);
    server::serve(listener, identity.tls, app, shutdown()).await;
    ExitCode::SUCCESS
}

async fn shutdown() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
    tracing::info!("shutting down");
}
