//! First-start setup of the cluster's private CA, the coordinator's TLS certificate
//! and the admin token. Everything lives in the coordinator's data directory.

use std::path::Path;

use anyhow::{Context, Result};
use rcgen::{
    date_time_ymd, BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};
use symbion_core::conn::TLS_NAME;
use symbion_core::security::{random_hex, write_secret};

pub struct Material {
    pub ca_pem: String,
    pub server_pem: String,
    pub server_key: String,
    pub admin_token: String,
}

pub fn load_or_create(dir: &Path) -> Result<Material> {
    std::fs::create_dir_all(dir)
        .with_context(|| format!("cannot create data directory {}", dir.display()))?;

    let ca_path = dir.join("ca.pem");
    let server_path = dir.join("server.pem");
    let server_key_path = dir.join("server.key");
    let admin_path = dir.join("admin-token");

    if !(ca_path.exists() && server_path.exists() && server_key_path.exists()) {
        tracing::info!("first start: generating the cluster CA and the coordinator certificate");
        let ca_key = KeyPair::generate()?;
        let mut ca_params = CertificateParams::new(Vec::<String>::new())?;
        ca_params.distinguished_name.push(DnType::CommonName, "Symbion cluster CA");
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        ca_params.not_before = date_time_ymd(2024, 1, 1);
        ca_params.not_after = date_time_ymd(2074, 1, 1);
        let ca_cert = ca_params.self_signed(&ca_key)?;

        let server_key = KeyPair::generate()?;
        let mut sp = CertificateParams::new(vec![TLS_NAME.to_string()])?;
        sp.distinguished_name.push(DnType::CommonName, TLS_NAME);
        sp.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        sp.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        sp.not_before = date_time_ymd(2024, 1, 1);
        sp.not_after = date_time_ymd(2074, 1, 1);
        let server_cert = sp.signed_by(&server_key, &ca_cert, &ca_key)?;

        std::fs::write(&ca_path, ca_cert.pem())?;
        write_secret(&dir.join("ca.key"), &ca_key.serialize_pem())?;
        std::fs::write(&server_path, server_cert.pem())?;
        write_secret(&server_key_path, &server_key.serialize_pem())?;
    }

    if !admin_path.exists() {
        write_secret(&admin_path, &random_hex(32))?;
        tracing::info!("generated a new admin token: {}", admin_path.display());
    }

    Ok(Material {
        ca_pem: std::fs::read_to_string(&ca_path)?,
        server_pem: std::fs::read_to_string(&server_path)?,
        server_key: std::fs::read_to_string(&server_key_path)?,
        admin_token: std::fs::read_to_string(&admin_path)?.trim().to_string(),
    })
}
