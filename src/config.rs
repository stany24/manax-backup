//! Configuration by environment.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// `MANAX_BACKUP_DIR`: the copy, its index, the key, the certificate and the logs.
    pub storage: PathBuf,
    /// `MANAX_BACKUP_LISTEN`.
    pub listen: SocketAddr,
}

#[derive(Debug, thiserror::Error)]
#[error("MANAX_BACKUP_LISTEN is not an address and port: {0}")]
pub struct ConfigError(String);

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from(|name| std::env::var(name).ok())
    }

    fn from(variable: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let set = |name| variable(name).filter(|value| !value.is_empty());
        let listen = match set("MANAX_BACKUP_LISTEN") {
            Some(text) => text.parse().map_err(|_| ConfigError(text))?,
            None => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 8443)),
        };
        Ok(Self {
            storage: set("MANAX_BACKUP_DIR").map_or_else(|| "data".into(), PathBuf::from),
            listen,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_values() {
        let config = Config::from(|_| None).unwrap();
        assert_eq!(config.storage, PathBuf::from("data"));
        assert_eq!(config.listen.port(), 8443);
        let config = Config::from(|name| match name {
            "MANAX_BACKUP_DIR" => Some("/backup".into()),
            _ => Some("127.0.0.1:1".into()),
        })
        .unwrap();
        assert_eq!(config.storage, PathBuf::from("/backup"));
        assert_eq!(config.listen, SocketAddr::from(([127, 0, 0, 1], 1)));
        assert!(Config::from(|_| Some("nowhere".into())).is_err());
    }
}
