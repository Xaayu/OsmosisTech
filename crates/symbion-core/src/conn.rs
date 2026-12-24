//! Client-side TLS connection to the coordinator.

use std::time::Duration;

use anyhow::{anyhow, Result};
use tonic::transport::{Certificate, Channel, ClientTlsConfig};

use crate::proto::symbion_client::SymbionClient;
use crate::security::error_chain;

/// The name inside the coordinator's certificate. We verify THIS name (not the IP
/// address we dial), because trust comes from the private CA that signed it.
pub const TLS_NAME: &str = "symbion-coordinator";

/// Fail fast (no retrying) if the CA certificate itself is unusable, e.g. a truncated
/// join code. Connection problems are different: those are worth retrying.
pub fn validate_ca(ca_pem: &str) -> Result<()> {
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca_pem))
        .domain_name(TLS_NAME);
    Channel::from_static("https://localhost:1")
        .tls_config(tls)
        .map(|_| ())
        .map_err(|e| {
            anyhow!(
                "the cluster CA certificate is not valid ({}). \
                 If you pasted a join code, copy it again as ONE line.",
                error_chain(&e)
            )
        })
}

/// Connect over TLS, trusting only the given cluster CA.
pub async fn connect(addr: &str, ca_pem: &str) -> Result<SymbionClient<Channel>> {
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca_pem))
        .domain_name(TLS_NAME);
    let channel = Channel::from_shared(format!("https://{addr}"))
        .map_err(|e| anyhow!("bad coordinator address '{addr}': {e}"))?
        .tls_config(tls)
        .map_err(|e| anyhow!("TLS setup failed: {}", error_chain(&e)))?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await
        .map_err(|e| {
            anyhow!(
                "cannot connect to the coordinator at {addr}: {}\n  \
                 (is it running? is the address right? does this CA belong to that coordinator?)",
                error_chain(&e)
            )
        })?;
    Ok(SymbionClient::new(channel))
}
