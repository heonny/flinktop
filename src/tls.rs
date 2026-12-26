//! TLS settings for clusters with `security.ssl.rest.enabled`.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use clap::Args;
use rustls::crypto::aws_lc_rs;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::sign::CertifiedKey;
use ureq::tls::{Certificate, ClientCert, PemItem, PrivateKey, RootCerts, TlsConfig, parse_pem};

#[derive(Debug, Default, Args)]
pub struct TlsArgs {
    /// PEM file with the CA certificates to trust instead of the public ones
    #[arg(long, value_name = "FILE")]
    ca_cert: Option<PathBuf>,

    /// PEM file with the certificate to present, for clusters that ask for one
    #[arg(long, value_name = "FILE", requires = "client_key")]
    client_cert: Option<PathBuf>,

    /// PEM file with the private key of --client-cert
    #[arg(long, value_name = "FILE", requires = "client_cert")]
    client_key: Option<PathBuf>,

    /// Accept any certificate, which lets anyone in between read and change the answers
    #[arg(long, conflicts_with = "ca_cert")]
    pub insecure: bool,
}

impl TlsArgs {
    pub fn config(&self) -> anyhow::Result<TlsConfig> {
        let mut config = TlsConfig::builder().disable_verification(self.insecure);
        if let Some(path) = &self.ca_cert {
            config = config.root_certs(RootCerts::new_with_certs(&certificates(path)?));
        }
        if let (Some(certificate), Some(key)) = (&self.client_cert, &self.client_key) {
            let private_key = PrivateKey::from_pem(&read(key)?)
                .with_context(|| format!("no private key in {}", key.display()))?;
            let chain = certificates(certificate)?;
            check_pair(&chain, &private_key).with_context(|| {
                format!(
                    "the key in {} does not belong to the certificate in {}",
                    key.display(),
                    certificate.display()
                )
            })?;
            config = config.client_cert(Some(ClientCert::new_with_certs(&chain, private_key)));
        }
        Ok(config.build())
    }
}

/// ureq takes the pair as it is and panics at the first request if it does not match.
fn check_pair(chain: &[Certificate<'static>], key: &PrivateKey<'static>) -> anyhow::Result<()> {
    let chain = chain
        .iter()
        .map(|certificate| CertificateDer::from(certificate.der().to_vec()))
        .collect();
    let key = PrivateKeyDer::try_from(key.der().to_vec()).map_err(anyhow::Error::msg)?;
    CertifiedKey::from_der(chain, key, &aws_lc_rs::default_provider())?;
    Ok(())
}

fn read(path: &Path) -> anyhow::Result<Vec<u8>> {
    std::fs::read(path).with_context(|| format!("cannot read {}", path.display()))
}

fn certificates(path: &Path) -> anyhow::Result<Vec<Certificate<'static>>> {
    let pem = read(path)?;
    let mut certificates = Vec::new();
    for item in parse_pem(&pem) {
        let item = item.with_context(|| format!("{} is not valid PEM", path.display()))?;
        if let PemItem::Certificate(certificate) = item {
            certificates.push(certificate);
        }
    }
    if certificates.is_empty() {
        bail!("no certificate in {}", path.display());
    }
    Ok(certificates)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn says_which_file_is_wrong() {
        let error = |path: &str| {
            let args = TlsArgs {
                ca_cert: Some(path.into()),
                ..TlsArgs::default()
            };
            args.config().err().unwrap().to_string()
        };

        assert!(error("/does/not/exist.pem").contains("cannot read /does/not/exist.pem"));
        assert!(error("Cargo.toml").contains("no certificate in Cargo.toml"));
    }
}
