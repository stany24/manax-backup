//! What the main server knows this server by: the key it sends, and the certificate it trusts by its fingerprint.
//! Both are generated on first start and kept in the storage folder, readable by this program alone.

use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write as _};
use std::path::Path;
use std::sync::Arc;

use sha2::{Digest, Sha256};
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};

pub struct Identity {
    pub key: String,
    /// SHA-256 of the certificate, lowercase hexadecimal.
    pub fingerprint: String,
    pub tls: Arc<ServerConfig>,
    /// Whether this start generated the key or the certificate.
    pub generated: bool,
}

impl Identity {
    pub fn load_or_generate(folder: &Path) -> io::Result<Self> {
        let mut generated = false;
        let key_file = folder.join("key");
        if !key_file.exists() {
            let mut bytes = [0; 32];
            getrandom::fill(&mut bytes).map_err(io::Error::other)?;
            write_private(&key_file, &hex(&bytes))?;
            generated = true;
        }
        let key = fs::read_to_string(&key_file)?.trim().to_owned();
        if key.is_empty() {
            return Err(io::Error::other("the key file is empty: delete it to get a new key"));
        }

        let (certificate_file, private_file) = (folder.join("cert.pem"), folder.join("key.pem"));
        // The certificate is written last: without it, neither is complete.
        if !certificate_file.exists() || !private_file.exists() {
            let made = rcgen::generate_simple_self_signed(["manax-backup".to_owned()]).map_err(io::Error::other)?;
            write_private(&private_file, &made.signing_key.serialize_pem())?;
            write_private(&certificate_file, &made.cert.pem())?;
            generated = true;
        }
        let certificate = CertificateDer::from_pem_file(&certificate_file).map_err(io::Error::other)?;
        let private = PrivateKeyDer::from_pem_file(&private_file).map_err(io::Error::other)?;
        let fingerprint = hex(&Sha256::digest(&certificate));
        let tls = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?
            .with_no_client_auth()
            .with_single_cert(vec![certificate], private)
            .map_err(io::Error::other)?;
        Ok(Self {
            key,
            fingerprint,
            tls: Arc::new(tls),
            generated,
        })
    }
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

fn write_private(path: &Path, text: &str) -> io::Result<()> {
    let partial = path.with_added_extension("new");
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&partial)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(partial, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_key_is_refused() {
        let folder = tempfile::tempdir().unwrap();
        fs::write(folder.path().join("key"), "\n").unwrap();
        let refused = Identity::load_or_generate(folder.path()).err().unwrap();
        assert!(refused.to_string().contains("key file is empty"), "{refused}");
    }

    #[test]
    fn generated_once_and_kept() {
        let folder = tempfile::tempdir().unwrap();
        let first = Identity::load_or_generate(folder.path()).unwrap();
        let second = Identity::load_or_generate(folder.path()).unwrap();
        assert!(first.generated);
        assert!(!second.generated);
        assert_eq!(first.key, second.key);
        assert_eq!(first.key.len(), 64);
        assert_eq!(first.fingerprint, second.fingerprint);
        #[cfg(unix)]
        for name in ["key", "key.pem"] {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(folder.path().join(name)).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{name}");
        }
    }
}
