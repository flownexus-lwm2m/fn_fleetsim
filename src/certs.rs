// Copyright (c) 2026 Jonas Remmert
//
// SPDX-License-Identifier: Apache-2.0

//! X.509 certificate provisioning helpers for DTLS 1.2 fleet runs.
//!
//! Generates a vendor-neutral local test CA (`init-ca`) and per-endpoint
//! ECDSA P-256 credentials (`ca-root.pem`, `device-chain.pem`, `device.key`)
//! signed by a user-supplied CA (1-tier root or 2-tier intermediate + root).

use crate::error::FleetSimError;
use openssl::asn1::{Asn1Integer, Asn1Time};
use openssl::bn::{BigNum, MsbOption};
use openssl::ec::{EcGroup, EcKey};
use openssl::hash::MessageDigest;
use openssl::nid::Nid;
use openssl::pkey::{PKey, Private};
use openssl::x509::extension::{
    AuthorityKeyIdentifier, BasicConstraints, ExtendedKeyUsage, KeyUsage, SubjectKeyIdentifier,
};
use openssl::x509::{X509Builder, X509NameBuilder, X509VerifyResult, X509};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

const MAX_CERT_DAYS: u32 = 36_500;

/// Paths created by [`init_ca`].
#[derive(Debug, Clone)]
pub struct CaBundlePaths {
    pub ca_cert: PathBuf,
    pub ca_key: PathBuf,
}

/// Options for [`provision_fleet_certs`].
#[derive(Debug, Clone)]
pub struct ProvisionOptions {
    pub endpoints: Vec<String>,
    pub out_dir: PathBuf,
    pub ca_cert_path: PathBuf,
    pub ca_key_path: PathBuf,
    pub ca_root_path: Option<PathBuf>,
    pub days: u32,
    pub force: bool,
}

/// Result summary from [`provision_fleet_certs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionSummary {
    pub out_dir: PathBuf,
    pub generated: usize,
    pub skipped: usize,
}

/// Generate a self-signed ECDSA P-256 local test CA (`ca-cert.pem` and `ca-key.pem`).
pub fn init_ca(
    out_dir: &Path,
    common_name: &str,
    days: u32,
    force: bool,
) -> Result<CaBundlePaths, FleetSimError> {
    validate_days(days)?;
    if common_name.trim().is_empty() {
        return Err(FleetSimError::Config(
            "CA common name must not be empty".into(),
        ));
    }

    fs::create_dir_all(out_dir)?;
    let ca_cert = out_dir.join("ca-cert.pem");
    let ca_key = out_dir.join("ca-key.pem");

    if !force && (ca_cert.exists() || ca_key.exists()) {
        return Err(FleetSimError::Config(format!(
            "CA files already exist in {} (pass --force to overwrite)",
            out_dir.display()
        )));
    }

    let pkey = generate_p256_key()?;
    let mut name_builder = X509NameBuilder::new().map_err(ossl_err)?;
    name_builder
        .append_entry_by_text("CN", common_name.trim())
        .map_err(ossl_err)?;
    let name = name_builder.build();

    let serial = random_serial()?;
    let not_before = Asn1Time::days_from_now(0).map_err(ossl_err)?;
    let not_after = Asn1Time::days_from_now(days).map_err(ossl_err)?;

    let mut builder = X509Builder::new().map_err(ossl_err)?;
    builder.set_version(2).map_err(ossl_err)?;
    builder.set_serial_number(&serial).map_err(ossl_err)?;
    builder.set_subject_name(&name).map_err(ossl_err)?;
    builder.set_issuer_name(&name).map_err(ossl_err)?;
    builder.set_pubkey(&pkey).map_err(ossl_err)?;
    builder.set_not_before(&not_before).map_err(ossl_err)?;
    builder.set_not_after(&not_after).map_err(ossl_err)?;

    let bc = BasicConstraints::new()
        .critical()
        .ca()
        .build()
        .map_err(ossl_err)?;
    builder.append_extension(bc).map_err(ossl_err)?;

    let ku = KeyUsage::new()
        .critical()
        .key_cert_sign()
        .crl_sign()
        .build()
        .map_err(ossl_err)?;
    builder.append_extension(ku).map_err(ossl_err)?;

    let ski = SubjectKeyIdentifier::new()
        .build(&builder.x509v3_context(None, None))
        .map_err(ossl_err)?;
    builder.append_extension(ski).map_err(ossl_err)?;

    let aki = AuthorityKeyIdentifier::new()
        .keyid(false)
        .issuer(false)
        .build(&builder.x509v3_context(None, None))
        .map_err(ossl_err)?;
    builder.append_extension(aki).map_err(ossl_err)?;

    builder
        .sign(&pkey, MessageDigest::sha256())
        .map_err(ossl_err)?;
    let cert = builder.build();

    let cert_pem = cert.to_pem().map_err(ossl_err)?;
    let key_pem = pkey.private_key_to_pem_pkcs8().map_err(ossl_err)?;

    fs::write(&ca_cert, cert_pem)?;
    write_secret_file(&ca_key, &key_pem)?;

    Ok(CaBundlePaths { ca_cert, ca_key })
}

/// Provision per-endpoint DTLS X.509 credentials (`ca-root.pem`, `device-chain.pem`, `device.key`).
pub fn provision_fleet_certs(opts: &ProvisionOptions) -> Result<ProvisionSummary, FleetSimError> {
    validate_days(opts.days)?;
    if opts.endpoints.is_empty() {
        return Err(FleetSimError::Config(
            "no endpoints to provision certificates for".into(),
        ));
    }

    let ca_cert_bytes =
        fs::read(&opts.ca_cert_path).map_err(|source| FleetSimError::ConfigRead {
            path: opts.ca_cert_path.clone(),
            source,
        })?;
    let ca_chain = X509::stack_from_pem(&ca_cert_bytes).map_err(|e| {
        FleetSimError::Config(format!(
            "invalid CA certificate PEM '{}': {e}",
            opts.ca_cert_path.display()
        ))
    })?;
    if ca_chain.is_empty() {
        return Err(FleetSimError::Config(format!(
            "no certificates found in '{}'",
            opts.ca_cert_path.display()
        )));
    }
    let signing_ca = &ca_chain[0];

    let ca_key_bytes = fs::read(&opts.ca_key_path).map_err(|source| FleetSimError::ConfigRead {
        path: opts.ca_key_path.clone(),
        source,
    })?;
    let ca_key = PKey::private_key_from_pem(&ca_key_bytes).map_err(|e| {
        FleetSimError::Config(format!(
            "invalid CA private key PEM '{}': {e}",
            opts.ca_key_path.display()
        ))
    })?;

    let signing_pub = signing_ca.public_key().map_err(ossl_err)?;
    if !signing_pub.public_eq(&ca_key) {
        return Err(FleetSimError::Config(format!(
            "CA private key '{}' does not match signing certificate '{}'",
            opts.ca_key_path.display(),
            opts.ca_cert_path.display()
        )));
    }

    let ca_root_pem = match &opts.ca_root_path {
        Some(root_path) => {
            let bytes = fs::read(root_path).map_err(|source| FleetSimError::ConfigRead {
                path: root_path.clone(),
                source,
            })?;
            let roots = X509::stack_from_pem(&bytes).map_err(|e| {
                FleetSimError::Config(format!(
                    "invalid root CA PEM '{}': {e}",
                    root_path.display()
                ))
            })?;
            if roots.is_empty() {
                return Err(FleetSimError::Config(format!(
                    "no certificates found in root CA '{}'",
                    root_path.display()
                )));
            }
            bytes
        }
        None => ca_chain
            .last()
            .expect("non-empty ca_chain")
            .to_pem()
            .map_err(ossl_err)?,
    };

    let root_certs = X509::stack_from_pem(&ca_root_pem).map_err(ossl_err)?;
    let chosen_root = root_certs
        .last()
        .ok_or_else(|| FleetSimError::Config("no root CA certificate found".into()))?;
    if chosen_root.issued(chosen_root) != X509VerifyResult::OK {
        return Err(FleetSimError::Config(
            "root CA certificate is not self-signed; pass --ca-root <root-ca.pem> or include the root CA in --ca-cert".into(),
        ));
    }
    let signing_is_root = root_certs
        .iter()
        .any(|r| r.to_der().ok() == signing_ca.to_der().ok());

    // For a 2-tier PKI (intermediate signing CA), append the intermediate(s) to device-chain.pem.
    let mut intermediate_chain_pem = Vec::new();
    let mut expected_intermediates = 0usize;
    if !signing_is_root {
        for cert in &ca_chain {
            let is_root = root_certs
                .iter()
                .any(|r| r.to_der().ok() == cert.to_der().ok());
            if !is_root {
                intermediate_chain_pem.extend_from_slice(&cert.to_pem().map_err(ossl_err)?);
                expected_intermediates += 1;
            }
        }
    }

    fs::create_dir_all(&opts.out_dir)?;

    let now = Asn1Time::days_from_now(0).map_err(ossl_err)?;
    let not_after = Asn1Time::days_from_now(opts.days).map_err(ossl_err)?;

    let mut generated = 0usize;
    let mut skipped = 0usize;

    for ep in &opts.endpoints {
        validate_cert_endpoint_name(ep)?;
        let ep_dir = opts.out_dir.join(ep);
        if !opts.force
            && endpoint_certs_valid(
                &ep_dir,
                &now,
                signing_ca,
                &signing_pub,
                &ca_root_pem,
                expected_intermediates,
            )
        {
            skipped += 1;
            continue;
        }

        fs::create_dir_all(&ep_dir)?;

        let dev_key = generate_p256_key()?;
        let mut subject_builder = X509NameBuilder::new().map_err(ossl_err)?;
        subject_builder
            .append_entry_by_text("CN", ep)
            .map_err(ossl_err)?;
        let subject = subject_builder.build();

        let serial = random_serial()?;
        let mut builder = X509Builder::new().map_err(ossl_err)?;
        builder.set_version(2).map_err(ossl_err)?;
        builder.set_serial_number(&serial).map_err(ossl_err)?;
        builder.set_subject_name(&subject).map_err(ossl_err)?;
        builder
            .set_issuer_name(signing_ca.subject_name())
            .map_err(ossl_err)?;
        builder.set_pubkey(&dev_key).map_err(ossl_err)?;
        builder.set_not_before(&now).map_err(ossl_err)?;
        builder.set_not_after(&not_after).map_err(ossl_err)?;

        let bc = BasicConstraints::new()
            .critical()
            .build()
            .map_err(ossl_err)?;
        builder.append_extension(bc).map_err(ossl_err)?;

        let ku = KeyUsage::new()
            .critical()
            .digital_signature()
            .key_agreement()
            .build()
            .map_err(ossl_err)?;
        builder.append_extension(ku).map_err(ossl_err)?;

        let eku = ExtendedKeyUsage::new()
            .client_auth()
            .build()
            .map_err(ossl_err)?;
        builder.append_extension(eku).map_err(ossl_err)?;

        let ski = SubjectKeyIdentifier::new()
            .build(&builder.x509v3_context(Some(signing_ca), None))
            .map_err(ossl_err)?;
        builder.append_extension(ski).map_err(ossl_err)?;

        let aki = AuthorityKeyIdentifier::new()
            .keyid(false)
            .issuer(false)
            .build(&builder.x509v3_context(Some(signing_ca), None))
            .map_err(ossl_err)?;
        builder.append_extension(aki).map_err(ossl_err)?;

        builder
            .sign(&ca_key, MessageDigest::sha256())
            .map_err(ossl_err)?;
        let leaf = builder.build();

        let mut chain_pem = leaf.to_pem().map_err(ossl_err)?;
        chain_pem.extend_from_slice(&intermediate_chain_pem);
        let key_pem = dev_key.private_key_to_pem_pkcs8().map_err(ossl_err)?;

        fs::write(ep_dir.join("ca-root.pem"), &ca_root_pem)?;
        fs::write(ep_dir.join("device-chain.pem"), &chain_pem)?;
        write_secret_file(&ep_dir.join("device.key"), &key_pem)?;
        generated += 1;
    }

    Ok(ProvisionSummary {
        out_dir: opts.out_dir.clone(),
        generated,
        skipped,
    })
}

fn validate_days(days: u32) -> Result<(), FleetSimError> {
    if days == 0 || days > MAX_CERT_DAYS {
        return Err(FleetSimError::Config(format!(
            "certificate validity --days must be between 1 and {MAX_CERT_DAYS}"
        )));
    }
    Ok(())
}

fn generate_p256_key() -> Result<PKey<Private>, FleetSimError> {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).map_err(ossl_err)?;
    let ec_key = EcKey::generate(&group).map_err(ossl_err)?;
    PKey::from_ec_key(ec_key).map_err(ossl_err)
}

fn random_serial() -> Result<Asn1Integer, FleetSimError> {
    let mut bn = BigNum::new().map_err(ossl_err)?;
    bn.rand(127, MsbOption::MAYBE_ZERO, false)
        .map_err(ossl_err)?;
    if bn == BigNum::from_u32(0).map_err(ossl_err)? {
        bn = BigNum::from_u32(1).map_err(ossl_err)?;
    }
    bn.to_asn1_integer().map_err(ossl_err)
}

fn validate_cert_endpoint_name(name: &str) -> Result<(), FleetSimError> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '/' || c == '\\')
    {
        return Err(FleetSimError::Config(format!(
            "invalid endpoint name '{name}' for certificate provisioning"
        )));
    }
    Ok(())
}

fn write_secret_file(path: &Path, bytes: &[u8]) -> Result<(), FleetSimError> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.set_permissions(fs::Permissions::from_mode(0o600))?;
    file.write_all(bytes)?;
    Ok(())
}

fn endpoint_certs_valid(
    ep_dir: &Path,
    now: &Asn1Time,
    signing_ca: &X509,
    signing_pub: &PKey<openssl::pkey::Public>,
    expected_ca_root_pem: &[u8],
    expected_intermediates: usize,
) -> bool {
    let Ok(ca_bytes) = fs::read(ep_dir.join("ca-root.pem")) else {
        return false;
    };
    if ca_bytes != expected_ca_root_pem {
        return false;
    }
    let Ok(ca_certs) = X509::stack_from_pem(&ca_bytes) else {
        return false;
    };
    if ca_certs.is_empty()
        || ca_certs
            .iter()
            .any(|c| c.not_after() < now || c.not_before() > now)
    {
        return false;
    }

    let Ok(chain_bytes) = fs::read(ep_dir.join("device-chain.pem")) else {
        return false;
    };
    let Ok(chain_certs) = X509::stack_from_pem(&chain_bytes) else {
        return false;
    };
    if chain_certs.len() != 1 + expected_intermediates {
        return false;
    }
    let Some(leaf) = chain_certs.first() else {
        return false;
    };
    if leaf.not_after() < now || leaf.not_before() > now {
        return false;
    }
    if signing_ca.issued(leaf) != X509VerifyResult::OK {
        return false;
    }
    if !leaf.verify(signing_pub).unwrap_or(false) {
        return false;
    }

    let Ok(key_bytes) = fs::read(ep_dir.join("device.key")) else {
        return false;
    };
    let Ok(priv_key) = PKey::private_key_from_pem(&key_bytes) else {
        return false;
    };
    let Ok(leaf_pub) = leaf.public_key() else {
        return false;
    };
    leaf_pub.public_eq(&priv_key)
}

fn ossl_err(err: openssl::error::ErrorStack) -> FleetSimError {
    FleetSimError::Config(format!("OpenSSL error: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::FleetConfig;
    use tempfile::tempdir;

    #[test]
    fn init_ca_and_provision_validate_with_fleet_config() {
        let dir = tempdir().unwrap();
        let ca_dir = dir.path().join("ca");
        let certs_dir = dir.path().join("certs");

        let ca = init_ca(&ca_dir, "Test Fleet CA", 30, false).unwrap();
        assert!(ca.ca_cert.is_file());
        assert!(ca.ca_key.is_file());
        let key_mode = fs::metadata(&ca.ca_key).unwrap().permissions().mode() & 0o777;
        assert_eq!(key_mode, 0o600);

        // Refuses overwrite without --force.
        assert!(init_ca(&ca_dir, "Test Fleet CA", 30, false).is_err());

        let yaml = format!(
            r#"
server_uri: coaps://127.0.0.1:5684
tls_server_name: localhost
certs_dir: "{}"
native_sim:
  online_count: 2
  queue_count: 1
  endpoint_prefix: dtls
"#,
            certs_dir.display()
        );
        let cfg = FleetConfig::from_yaml_str(&yaml, None).unwrap();
        let endpoints: Vec<String> = cfg
            .build_device_specs()
            .into_iter()
            .map(|s| s.endpoint)
            .collect();

        let summary = provision_fleet_certs(&ProvisionOptions {
            endpoints: endpoints.clone(),
            out_dir: certs_dir.clone(),
            ca_cert_path: ca.ca_cert.clone(),
            ca_key_path: ca.ca_key.clone(),
            ca_root_path: None,
            days: 30,
            force: false,
        })
        .unwrap();
        assert_eq!(summary.generated, 3);
        assert_eq!(summary.skipped, 0);

        // FleetConfig::validate_certs must pass on provisioned certs.
        cfg.validate_certs().unwrap();

        // Check device.key mode and leaf CN.
        let dev_key_path = certs_dir.join("dtls-01/device.key");
        assert_eq!(
            fs::metadata(&dev_key_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let leaf =
            X509::from_pem(&fs::read(certs_dir.join("dtls-01/device-chain.pem")).unwrap()).unwrap();
        let cn = leaf
            .subject_name()
            .entries_by_nid(Nid::COMMONNAME)
            .next()
            .unwrap()
            .data()
            .to_string()
            .unwrap();
        assert_eq!(cn, "dtls-01");

        // Second run without --force skips all valid endpoints.
        let summary2 = provision_fleet_certs(&ProvisionOptions {
            endpoints: endpoints.clone(),
            out_dir: certs_dir.clone(),
            ca_cert_path: ca.ca_cert.clone(),
            ca_key_path: ca.ca_key.clone(),
            ca_root_path: None,
            days: 30,
            force: false,
        })
        .unwrap();
        assert_eq!(summary2.generated, 0);
        assert_eq!(summary2.skipped, 3);

        // With --force, regenerates all endpoints.
        let summary3 = provision_fleet_certs(&ProvisionOptions {
            endpoints,
            out_dir: certs_dir,
            ca_cert_path: ca.ca_cert,
            ca_key_path: ca.ca_key,
            ca_root_path: None,
            days: 30,
            force: true,
        })
        .unwrap();
        assert_eq!(summary3.generated, 3);
        assert_eq!(summary3.skipped, 0);
    }

    #[test]
    fn provision_two_tier_ca_includes_intermediate_in_device_chain() {
        let dir = tempdir().unwrap();
        let root_dir = dir.path().join("root");
        let root = init_ca(&root_dir, "Root Test CA", 60, false).unwrap();

        // Build an intermediate CA signed by root.
        let root_cert = X509::from_pem(&fs::read(&root.ca_cert).unwrap()).unwrap();
        let root_key = PKey::private_key_from_pem(&fs::read(&root.ca_key).unwrap()).unwrap();
        let inter_key = generate_p256_key().unwrap();
        let mut name = X509NameBuilder::new().unwrap();
        name.append_entry_by_text("CN", "Intermediate Test CA")
            .unwrap();
        let name = name.build();
        let now = Asn1Time::days_from_now(0).unwrap();
        let after = Asn1Time::days_from_now(45).unwrap();
        let mut builder = X509Builder::new().unwrap();
        builder.set_version(2).unwrap();
        builder
            .set_serial_number(&random_serial().unwrap())
            .unwrap();
        builder.set_subject_name(&name).unwrap();
        builder.set_issuer_name(root_cert.subject_name()).unwrap();
        builder.set_pubkey(&inter_key).unwrap();
        builder.set_not_before(&now).unwrap();
        builder.set_not_after(&after).unwrap();
        builder
            .append_extension(BasicConstraints::new().critical().ca().build().unwrap())
            .unwrap();
        builder.sign(&root_key, MessageDigest::sha256()).unwrap();
        let inter_cert = builder.build();

        let inter_cert_path = dir.path().join("inter-cert.pem");
        let inter_key_path = dir.path().join("inter-key.pem");
        fs::write(&inter_cert_path, inter_cert.to_pem().unwrap()).unwrap();
        write_secret_file(
            &inter_key_path,
            &inter_key.private_key_to_pem_pkcs8().unwrap(),
        )
        .unwrap();

        let certs_dir = dir.path().join("certs");
        let summary = provision_fleet_certs(&ProvisionOptions {
            endpoints: vec!["ep-01".into()],
            out_dir: certs_dir.clone(),
            ca_cert_path: inter_cert_path,
            ca_key_path: inter_key_path,
            ca_root_path: Some(root.ca_cert),
            days: 30,
            force: false,
        })
        .unwrap();
        assert_eq!(summary.generated, 1);

        let chain =
            X509::stack_from_pem(&fs::read(certs_dir.join("ep-01/device-chain.pem")).unwrap())
                .unwrap();
        assert_eq!(
            chain.len(),
            2,
            "device-chain.pem must contain leaf + intermediate"
        );

        // Intermediate CA without --ca-root must fail because the intermediate is not self-signed.
        let err = provision_fleet_certs(&ProvisionOptions {
            endpoints: vec!["ep-02".into()],
            out_dir: certs_dir,
            ca_cert_path: dir.path().join("inter-cert.pem"),
            ca_key_path: dir.path().join("inter-key.pem"),
            ca_root_path: None,
            days: 30,
            force: false,
        })
        .unwrap_err()
        .to_string();
        assert!(err.contains("not self-signed"), "unexpected error: {err}");
    }

    #[test]
    fn reprovisioning_with_different_ca_regenerates_certs() {
        let dir = tempdir().unwrap();
        let ca1 = init_ca(&dir.path().join("ca1"), "Fleet CA One", 30, false).unwrap();
        let ca2 = init_ca(&dir.path().join("ca2"), "Fleet CA Two", 30, false).unwrap();
        let certs_dir = dir.path().join("certs");

        let s1 = provision_fleet_certs(&ProvisionOptions {
            endpoints: vec!["ep-01".into()],
            out_dir: certs_dir.clone(),
            ca_cert_path: ca1.ca_cert,
            ca_key_path: ca1.ca_key,
            ca_root_path: None,
            days: 30,
            force: false,
        })
        .unwrap();
        assert_eq!(s1.generated, 1);
        assert_eq!(s1.skipped, 0);

        // Provisioning again with CA2 (without --force) must detect CA mismatch and regenerate.
        let s2 = provision_fleet_certs(&ProvisionOptions {
            endpoints: vec!["ep-01".into()],
            out_dir: certs_dir.clone(),
            ca_cert_path: ca2.ca_cert.clone(),
            ca_key_path: ca2.ca_key,
            ca_root_path: None,
            days: 30,
            force: false,
        })
        .unwrap();
        assert_eq!(s2.generated, 1);
        assert_eq!(s2.skipped, 0);

        let ca2_cert = X509::from_pem(&fs::read(&ca2.ca_cert).unwrap()).unwrap();
        let leaf =
            X509::from_pem(&fs::read(certs_dir.join("ep-01/device-chain.pem")).unwrap()).unwrap();
        assert!(leaf.verify(&ca2_cert.public_key().unwrap()).unwrap());
    }
}
