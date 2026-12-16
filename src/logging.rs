//! The console, and the shared log files in the storage folder (`logs/`). Panics are logged there too.

use std::io;
use std::path::Path;

use manax_library::logging::log_files;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

const RETAINED_DAYS: usize = 30;

pub fn init(storage: &Path) -> io::Result<()> {
    tracing_subscriber::registry()
        .with(LevelFilter::INFO)
        .with(tracing_subscriber::fmt::layer())
        .with(log_files(storage.join("logs"), RETAINED_DAYS)?)
        .try_init()
        .map_err(io::Error::other)?;
    std::panic::set_hook(Box::new(|info| tracing::error!("{info}")));
    Ok(())
}
