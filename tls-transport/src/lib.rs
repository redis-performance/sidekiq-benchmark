//! redis-rs and the queue libraries own their sockets. Wrap their TLS connector
//! so every physical handshake is observed once, before Redis initialization.
use anyhow::{bail, Context, Result};
use clap::{Args, ValueEnum};
use rustls::{pki_types::ServerName, ClientConfig, RootCertStore};
use std::{
    fs::File,
    io::{self, BufReader},
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::Instant,
};
use tokio::io::{AsyncRead, AsyncWrite};
pub use transport::client;
mod stats;
pub use stats::snapshot;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum Group {
    #[default]
    X25519,
    #[value(name = "X25519MLKEM768")]
    Hybrid,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Provider {
    Ring,
    #[value(name = "aws-lc")]
    AwsLc,
}

#[derive(Args, Clone, Debug, Default)]
pub struct Options {
    /// Select the crypto provider for this run. Explicit groups use AWS-LC when built in.
    #[arg(long = "tls-provider", value_enum)]
    pub provider: Option<Provider>,
    /// Offer exactly one TLS 1.3 group and TLS_AES_128_GCM_SHA256.
    #[arg(long = "tls-groups", value_enum, ignore_case = true)]
    pub group: Option<Group>,
    /// Verify the TLS endpoint hostname with roots from this PEM file.
    #[arg(long = "tls-ca")]
    pub ca: Option<PathBuf>,
    /// Successful TLS handshake latency percentiles (up to six decimal places).
    #[arg(long = "tls-percentiles", value_name = "LIST")]
    pub percentiles: Option<String>,
}

static PRIVATE_VERIFIER: OnceLock<Arc<rustls::client::WebPkiServerVerifier>> = OnceLock::new();

pub struct Summary {
    pending: bool,
}
impl Summary {
    pub fn finish(mut self) -> io::Result<()> {
        self.pending = false;
        stats::print(io::stdout().lock())
    }
}
impl Drop for Summary {
    fn drop(&mut self) {
        if self.pending {
            let _ = stats::print(io::stderr().lock());
        }
    }
}

pub fn initialize(
    options: &Options,
    tls: bool,
    insecure: bool,
    workload_percentiles: &[String],
) -> Result<Summary> {
    if !tls && (options.group.is_some() || options.ca.is_some() || options.provider.is_some()) {
        bail!("TLS group, CA and provider options require a TLS endpoint");
    }
    if insecure && options.ca.is_some() {
        bail!("a private CA cannot be combined with insecure certificate verification");
    }
    let selected =
        options
            .provider
            .unwrap_or(if cfg!(feature = "aws-lc") && options.group.is_some() {
                Provider::AwsLc
            } else {
                Provider::Ring
            });
    let (mut provider, name) = match selected {
        Provider::Ring => (rustls::crypto::ring::default_provider(), "ring"),
        #[cfg(feature = "aws-lc")]
        Provider::AwsLc => (rustls::crypto::aws_lc_rs::default_provider(), "aws-lc-rs"),
        #[cfg(not(feature = "aws-lc"))]
        Provider::AwsLc => bail!("AWS-LC unavailable; rebuild with --features pq-tls"),
    };
    if let Some(group) = options.group {
        let id = match group {
            Group::X25519 => rustls::NamedGroup::X25519,
            Group::Hybrid => rustls::NamedGroup::X25519MLKEM768,
        };
        provider.kx_groups.retain(|g| g.name() == id);
        if provider.kx_groups.is_empty() {
            bail!("group {id:?} unavailable in {name} build; rebuild with --features pq-tls");
        }
        // Excluding every TLS 1.2 suite also excludes TLS 1.2 from the
        // redis-rs configuration constructed using this provider.
        provider
            .cipher_suites
            .retain(|s| s.suite() == rustls::CipherSuite::TLS13_AES_128_GCM_SHA256);
        if provider.cipher_suites.is_empty() {
            bail!("TLS_AES_128_GCM_SHA256 unavailable");
        }
    }
    provider
        .install_default()
        .map_err(|_| anyhow::anyhow!("TLS provider was already installed"))?;
    if let Some(path) = &options.ca {
        let mut reader = BufReader::new(File::open(path).context("open TLS CA file")?);
        let mut roots = RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut reader) {
            roots.add(cert?)?;
        }
        if roots.is_empty() {
            bail!("TLS CA file contains no certificates");
        }
        let verifier = rustls::client::WebPkiServerVerifier::builder(Arc::new(roots)).build()?;
        PRIVATE_VERIFIER
            .set(verifier)
            .map_err(|_| anyhow::anyhow!("CA already configured"))?;
    }
    if tls {
        let defaults = workload_percentiles
            .iter()
            .filter_map(|s| match s.as_str() {
                "p999" => Some("99.9"),
                "p9999" => Some("99.99"),
                other => other.strip_prefix('p'),
            })
            .collect::<Vec<_>>()
            .join(",");
        stats::initialize(
            name,
            options.group,
            options.percentiles.as_deref().unwrap_or(&defaults),
        )?;
    }
    Ok(Summary { pending: true })
}

pub struct TlsConnector(transport::TlsConnector);

impl From<Arc<ClientConfig>> for TlsConnector {
    fn from(config: Arc<ClientConfig>) -> Self {
        let mut config = config;
        if let Some(verifier) = PRIVATE_VERIFIER.get() {
            Arc::make_mut(&mut config)
                .dangerous()
                .set_certificate_verifier(verifier.clone());
        }
        Self(transport::TlsConnector::from(config))
    }
}

impl TlsConnector {
    pub async fn connect<IO: AsyncRead + AsyncWrite + Unpin>(
        &self,
        domain: ServerName<'static>,
        stream: IO,
    ) -> io::Result<client::TlsStream<IO>> {
        let mut sample = stats::Attempt::new(Instant::now());
        let result = self.0.connect(domain, stream).await;
        sample.finish(result.as_ref().map(|stream| stream.get_ref().1).ok());
        result
    }
}
