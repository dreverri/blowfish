//! TLS for the metadata catalog's Postgres connections (rustls).
//!
//! The URL takes libpq's spelling. `sslmode` is `disable`, `prefer` (the default: TLS when the
//! server offers it), `require`, `verify-ca`, or `verify-full`; whenever TLS is used, the server's
//! certificate chain and host name are verified, so `require` is as strict as `verify-full`.
//! `sslrootcert` names a PEM file of extra trusted CAs (for example, Amazon RDS's bundle); the
//! platform's roots and Mozilla's are always trusted.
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
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| Error::Config("TLS setup failed"))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(tokio_postgres_rustls::MakeRustlsConnect::new(config))
}

#[cfg(test)]
mod tests {
    use super::{Parsed, parse};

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
