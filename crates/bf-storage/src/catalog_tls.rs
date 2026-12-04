//! TLS for the metadata catalog's Postgres connections (rustls).
//!
//! The URL takes libpq's spelling. `sslmode` is `disable`, `prefer` (the default: TLS when the
//! server offers it), `require`, `verify-ca`, or `verify-full`; whenever TLS is used, the server's
//! certificate chain and host name are verified, so `require` is as strict as `verify-full`.
//! `sslrootcert` names a PEM file of extra trusted CAs (for example, Amazon RDS's bundle); the
//! platform's roots and Mozilla's are always trusted.
//!
//! Google Cloud SQL's certificates name the instance as a fully qualified DNS name with a trailing
//! dot (`<id>.<region>.sql.goog.`), which rustls never matches. [`TrailingDot`] accepts such a name
//! after the chain has verified; connect with `host=<that name> hostaddr=<the instance IP>`.
use crate::Error;
use std::sync::Arc;

/// A URL with the libpq options tokio-postgres does not know rewritten, and the CA file it named.
#[derive(Debug, PartialEq)]
pub(crate) struct Parsed {
    pub url: String,
    pub root_cert: Option<String>,
}

fn sslmode(value: &str) -> Result<&str, Error> {
    match value {
        "disable" | "prefer" | "require" => Ok(value),
        "verify-ca" | "verify-full" => Ok("require"),
        _ => Err(Error::Config(
            "catalog sslmode must be disable, prefer, require, verify-ca, or verify-full",
        )),
    }
}

pub(crate) fn parse(url: &str) -> Result<Parsed, Error> {
    let mut root_cert = None;
    if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        let mut parsed = url::Url::parse(url).map_err(|_| Error::Config("invalid catalog URL"))?;
        let mut kept = vec![];
        for (key, value) in parsed.query_pairs() {
            match &*key {
                "sslrootcert" => root_cert = Some(value.into_owned()),
                "sslmode" => kept.push((key.into_owned(), sslmode(&value)?.to_string())),
                _ => kept.push((key.into_owned(), value.into_owned())),
            }
        }
        if kept.is_empty() {
            parsed.set_query(None);
        } else {
            parsed.query_pairs_mut().clear().extend_pairs(kept);
        }
        return Ok(Parsed {
            url: parsed.into(),
            root_cert,
        });
    }
    // key=value form. Quoted values may hold spaces; keep each pair's text as written.
    let mut pairs = vec![];
    let mut rest = url.trim();
    while !rest.is_empty() {
        let end = pair_end(rest);
        let pair = &rest[..end];
        rest = rest[end..].trim_start();
        match pair.split_once('=').map(|(k, v)| (k.trim(), v.trim())) {
            Some(("sslrootcert", v)) => root_cert = Some(unquote(v)),
            Some(("sslmode", v)) => pairs.push(format!("sslmode={}", sslmode(&unquote(v))?)),
            _ => pairs.push(pair.to_string()),
        }
    }
    Ok(Parsed {
        url: pairs.join(" "),
        root_cert,
    })
}

fn pair_end(s: &str) -> usize {
    let (mut quoted, mut escaped) = (false, false);
    for (i, c) in s.char_indices() {
        match c {
            _ if escaped => escaped = false,
            '\\' => escaped = true,
            '\'' => quoted = !quoted,
            c if c.is_whitespace() && !quoted => return i,
            _ => {}
        }
    }
    s.len()
}

fn unquote(v: &str) -> String {
    let v = v
        .strip_prefix('\'')
        .and_then(|v| v.strip_suffix('\''))
        .unwrap_or(v);
    v.replace("\\'", "'").replace("\\\\", "\\")
}

/// The connector: platform roots, Mozilla's roots, and `root_cert`'s CAs.
pub(crate) fn connector(
    root_cert: Option<&str>,
) -> Result<tokio_postgres_rustls::MakeRustlsConnect, Error> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    // Unreadable platform certificates are skipped, as every rustls client does.
    let _ = roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    if let Some(path) = root_cert {
        let certs = CertificateDer::pem_file_iter(path)
            .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
            .map_err(|_| Error::Config("cannot read the catalog's sslrootcert PEM file"))?;
        if certs.is_empty() {
            return Err(Error::Config(
                "the catalog's sslrootcert file holds no certificate",
            ));
        }
        for cert in certs {
            roots.add(cert).map_err(|_| {
                Error::Config("the catalog's sslrootcert file holds an invalid certificate")
            })?;
        }
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let webpki = rustls::client::WebPkiServerVerifier::builder_with_provider(
        Arc::new(roots),
        provider.clone(),
    )
    .build()
    .map_err(|_| Error::Config("TLS setup failed"))?;
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::Config("TLS setup failed"))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(TrailingDot(webpki)))
        .with_no_client_auth();
    Ok(tokio_postgres_rustls::MakeRustlsConnect::new(config))
}

/// The standard verifier, except that a certificate whose DNS names differ from the server name
/// only by a trailing dot is accepted. rustls checks the name last, after the chain, validity
/// dates, and revocation, so a name-only failure means everything else verified.
#[derive(Debug)]
struct TrailingDot(Arc<rustls::client::WebPkiServerVerifier>);

impl rustls::client::danger::ServerCertVerifier for TrailingDot {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        server_name: &rustls::pki_types::ServerName<'_>,
        ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        use rustls::{CertificateError, Error::InvalidCertificate};
        let result =
            self.0
                .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now);
        match (&result, server_name) {
            (
                Err(InvalidCertificate(
                    CertificateError::NotValidForName
                    | CertificateError::NotValidForNameContext { .. },
                )),
                rustls::pki_types::ServerName::DnsName(name),
            ) if dns_names(end_entity)
                .iter()
                .any(|san| same_host(san, name.as_ref())) =>
            {
                Ok(rustls::client::danger::ServerCertVerified::assertion())
            }
            _ => result,
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// Exact host names (no wildcards), equal ignoring ASCII case and one trailing dot.
fn same_host(san: &str, name: &str) -> bool {
    let (san, name) = (
        san.strip_suffix('.').unwrap_or(san),
        name.strip_suffix('.').unwrap_or(name),
    );
    !san.is_empty() && !san.contains('*') && san.eq_ignore_ascii_case(name)
}

/// The certificate's subjectAltName DNS names.
fn dns_names(cert: &[u8]) -> Vec<String> {
    use x509_cert::der::Decode;
    use x509_cert::ext::pkix::{SubjectAltName, name::GeneralName};
    let Ok(cert) = x509_cert::Certificate::from_der(cert) else {
        return vec![];
    };
    match cert.tbs_certificate.get::<SubjectAltName>() {
        Ok(Some((_, SubjectAltName(names)))) => names
            .into_iter()
            .filter_map(|n| match n {
                GeneralName::DnsName(dns) => Some(dns.to_string()),
                _ => None,
            })
            .collect(),
        _ => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::{Parsed, parse, same_host};

    #[test]
    fn host_names_match_up_to_one_trailing_dot() {
        assert!(same_host("a.b.sql.goog.", "a.b.sql.goog"));
        assert!(same_host("A.b.sql.goog", "a.b.sql.goog."));
        assert!(!same_host("a.b.sql.goog.", "x.b.sql.goog"));
        assert!(!same_host("*.b.sql.goog.", "a.b.sql.goog"));
        assert!(!same_host(".", ""));
    }

    #[test]
    fn libpq_options_are_rewritten() {
        assert_eq!(
            parse("postgres://u@db.example:5432/bf?sslmode=verify-full&sslrootcert=/ca.pem")
                .unwrap(),
            Parsed {
                url: "postgres://u@db.example:5432/bf?sslmode=require".into(),
                root_cert: Some("/ca.pem".into()),
            }
        );
        assert_eq!(
            parse("postgres://u@h/bf").unwrap(),
            Parsed {
                url: "postgres://u@h/bf".into(),
                root_cert: None
            }
        );
        assert_eq!(
            parse("host=h user=u sslmode=verify-ca sslrootcert='/a b.pem' password='x y'").unwrap(),
            Parsed {
                url: "host=h user=u sslmode=require password='x y'".into(),
                root_cert: Some("/a b.pem".into()),
            }
        );
        assert!(parse("host=h sslmode=allow").is_err());
    }
}
