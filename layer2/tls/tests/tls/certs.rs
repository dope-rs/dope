use rustls::pki_types;
use std::{fs, path, sync};

fn pair(dir: &path::Path, name: &str) -> (path::PathBuf, path::PathBuf) {
    let base = dir.join(name);
    (base.join("cert"), base.join("key"))
}

fn issue<const N: usize>(
    dir: &path::Path,
    name: &str,
    names: [&str; N],
    alg: &'static rcgen::SignatureAlgorithm,
) -> rcgen::Certificate {
    let base = dir.join(name);
    fs::create_dir(&base).expect("pair");
    crate::save(&base, crate::issue(crate::names(names), alg))
}

fn server(
    dir: &path::Path,
    names: &[&str],
    ca: Option<&path::Path>,
) -> sync::Arc<rustls::ServerConfig> {
    use dope_tls::{Certs, Server};
    let keys = Certs::<()>::open(names.iter().map(|s| pair(dir, s))).expect("open");
    let ca = ca.map(|file| dope_tls::Trust::roots(Some(file)).expect("client roots"));
    let door = Server::config(keys, &[], ca).expect("server");
    door.as_ref().clone()
}

fn look() {
    use std::time::{Duration, Instant};
    let start = Instant::now();
    while let Some(left) = Duration::from_secs(1).checked_sub(start.elapsed()) {
        use std::thread::park_timeout;
        park_timeout(left);
    }
}

fn dial(roots: sync::Arc<rustls::RootCertStore>) -> rustls::ClientConfig {
    use rustls::client::Resumption;
    let mut config = dope_tls::Client::config(roots, &[], None).expect("client");
    config.resumption = Resumption::disabled();
    config
}

fn leaf(
    server: &sync::Arc<rustls::ServerConfig>,
    client: &sync::Arc<rustls::ClientConfig>,
    name: &'static str,
) -> Result<pki_types::CertificateDer<'static>, rustls::Error> {
    use crate::shake;
    let (_, peer) = shake(server.clone(), client.clone(), name)?;
    Ok(peer.peer_certificates().expect("chain")[0].clone())
}

fn unknown(server: &sync::Arc<rustls::ServerConfig>, client: &sync::Arc<rustls::ClientConfig>) {
    use rustls::CertificateError;
    assert!(matches!(leaf(server, client, "unknown.test"),
        Err(rustls::Error::InvalidCertificate(CertificateError::NotValidForNameContext {
            presented, ..
        })) if presented.iter().any(|s| s.contains("first.test"))));
}

#[test]
fn one() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "one");
    let first = issue(
        &dir,
        "first",
        ["first.test"],
        &rcgen::PKCS_ECDSA_P256_SHA256,
    );
    let server = server(&dir, &["first"], None);
    let mut client = dial(dope_tls::Trust::roots(Some(&pair(&dir, "first").0)).expect("roots"));
    unknown(&server, &client.clone().into());
    client.enable_sni = false;
    assert_eq!(
        leaf(&server, &client.into(), "first.test").expect("no SNI"),
        *first.der()
    );
}

#[test]
fn several() {
    use rcgen::PKCS_RSA_SHA256;
    use rustls::SignatureScheme;
    use std::slice::from_ref;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "many");
    let first = issue(
        &dir,
        "first",
        ["first.test"],
        &rcgen::PKCS_ECDSA_P256_SHA256,
    );
    let wild = issue(
        &dir,
        "wild",
        ["exact.test", "*.wild.test", "Upper.Test"],
        &rcgen::PKCS_ECDSA_P256_SHA256,
    );
    let rsa = issue(&dir, "rsa", ["exact.test"], &PKCS_RSA_SHA256);
    let ca = dir.join("ca");
    fs::write(&ca, first.pem() + &wild.pem() + &rsa.pem()).expect("bundle");
    let trust = dope_tls::Trust::roots(Some(&ca)).expect("roots");
    let server = server(&dir, &["first", "wild", "rsa"], None);
    let mut config = dial(trust.clone());
    let client = config.clone().into();
    for name in ["a.wild.test", "exact.test", "upper.test"] {
        assert_eq!(leaf(&server, &client, name).expect("matched"), *wild.der());
    }
    unknown(&server, &client);
    for name in ["a.b.wild.test", "wild.test"] {
        assert!(leaf(&server, &client, name).is_err());
    }
    config.enable_sni = false;
    assert_eq!(
        leaf(&server, &config.into(), "first.test").expect("no SNI"),
        *first.der()
    );
    let mut provider = dope_tls::Client::provider();
    let algs = &mut provider.signature_verification_algorithms;
    algs.mapping = from_ref(
        algs.mapping
            .iter()
            .find(|entry| entry.0 == SignatureScheme::RSA_PSS_SHA256)
            .expect("RSA"),
    );
    let client = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_root_certificates(trust)
        .with_no_client_auth();
    assert_eq!(
        leaf(&server, &client.into(), "exact.test").expect("RSA only"),
        *rsa.der()
    );
}

#[test]
fn renews() {
    use std::os::unix::fs::symlink;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "renew");
    let [old, next, last] = ["old", "next", "last"]
        .map(|name| issue(&dir, name, ["first.test"], &rcgen::PKCS_ECDSA_P256_SHA256));
    let ca = dir.join("ca");
    fs::write(&ca, old.pem() + &next.pem() + &last.pem()).expect("bundle");
    let client = dial(dope_tls::Trust::roots(Some(&ca)).expect("roots")).into();
    let link = dir.join("live");
    symlink("old", &link).expect("link");
    let server = server(&dir, &["live"], None);
    let (cert, key) = pair(&dir, "old");
    let (nextpem, file) = pair(&dir, "next");
    for turn in 0..30 {
        match turn {
            5 => {
                fs::copy(&nextpem, &cert).expect("new leaf");
            }
            10 => {
                fs::copy(&file, &key).expect("new key");
            }
            15 => fs::write(&cert, b"bad PEM").expect("bad leaf"),
            20 => {
                fs::remove_file(&link).expect("unlink");
                symlink("last", &link).expect("relink");
            }
            _ => {}
        }
        if matches!(turn, 5 | 10 | 15 | 20) {
            look();
        }
        let want = match turn {
            0..10 => &old,
            10..20 => &next,
            _ => &last,
        };
        assert_eq!(
            leaf(&server, &client, "first.test").expect("renew"),
            *want.der()
        );
    }
}

#[test]
fn apart() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "apart");
    let alg = &rcgen::PKCS_ECDSA_P256_SHA256;
    let first = issue(&dir, "first", ["first.test"], alg);
    let old = issue(&dir, "old", ["second.test"], alg);
    let new = issue(&dir, "new", ["second.test", "third.test"], alg);
    let ca = dir.join("ca");
    fs::write(&ca, first.pem() + &old.pem() + &new.pem()).expect("bundle");
    let client = dial(dope_tls::Trust::roots(Some(&ca)).expect("roots")).into();
    let server = server(&dir, &["first", "old"], None);
    let seen = |name| leaf(&server, &client, name).expect("served");
    assert_eq!(seen("second.test"), *old.der());
    fs::remove_file(pair(&dir, "first").1).expect("a key goes");
    let (from, to) = (pair(&dir, "new"), pair(&dir, "old"));
    fs::copy(from.0, to.0).expect("certificate");
    fs::copy(from.1, to.1).expect("key");
    look();
    for name in ["second.test", "third.test"] {
        assert_eq!(seen(name), *new.der());
    }
    assert_eq!(seen("first.test"), *first.der());
}

/// a config taken out of its door has a certificate for one thread only
#[test]
fn foreign() {
    use std::thread::spawn;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "foreign");
    let first = issue(
        &dir,
        "first",
        ["first.test"],
        &rcgen::PKCS_ECDSA_P256_SHA256,
    );
    let roots = dope_tls::Trust::roots(Some(&pair(&dir, "first").0)).expect("roots");
    let client = sync::Arc::new(dial(roots));
    let server = server(&dir, &["first"], None);
    assert_eq!(
        leaf(&server, &client, "first.test").expect("the first thread"),
        *first.der()
    );
    let ends = (server.clone(), client.clone());
    let other = spawn(move || leaf(&ends.0, &ends.1, "first.test").err());
    let refused = other.join().expect("the second thread").expect("refused");
    assert!(matches!(refused, rustls::Error::General(_)), "{refused}");
    assert!(leaf(&server, &client, "first.test").is_ok());
}

#[test]
fn clients() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "clients");
    let served = issue(&dir, "host", ["first.test"], &rcgen::PKCS_ECDSA_P256_SHA256);
    issue(
        &dir,
        "right",
        ["right.test"],
        &rcgen::PKCS_ECDSA_P256_SHA256,
    );
    issue(
        &dir,
        "wrong",
        ["wrong.test"],
        &rcgen::PKCS_ECDSA_P256_SHA256,
    );
    let der = dir.join("ca.der");
    fs::write(&der, served.der()).expect("DER");
    let trust = dope_tls::Trust::roots(Some(&der)).expect("root");
    let server = server(&dir, &["host"], Some(&pair(&dir, "right").0));
    let connect = |identity| {
        let (cert, key) = pair(&dir, identity);
        let client =
            dope_tls::Client::config(trust.clone(), &[], Some((&cert, &key))).expect("identity");
        leaf(&server, &client.into(), "first.test")
    };
    assert!(matches!(
        connect("wrong"),
        Err(rustls::Error::InvalidCertificate(_))
    ));
    assert_eq!(connect("right").expect("trusted"), *served.der());
}

#[test]
fn trust() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "trust");
    issue(
        &dir,
        "known",
        ["known.test"],
        &rcgen::PKCS_ECDSA_P256_SHA256,
    );
    issue(
        &dir,
        "other",
        ["other.test"],
        &rcgen::PKCS_ECDSA_P256_SHA256,
    );
    let [server, stray] = ["known", "other"].map(|name| server(&dir, &[name], None));
    let known = || dope_tls::Trust::roots(Some(&pair(&dir, "known").0)).expect("roots");
    for (trust, name, other) in [
        (dope_tls::Trust::from(known()), false, false),
        (dope_tls::Trust::Chain(known()), true, false),
        (dope_tls::Trust::Any, true, true),
    ] {
        let client = dope_tls::Client::config(trust, &[], None)
            .expect("client")
            .into();
        assert!(leaf(&server, &client, "known.test").is_ok());
        assert_eq!(leaf(&server, &client, "another.test").is_ok(), name);
        assert_eq!(leaf(&stray, &client, "other.test").is_ok(), other);
    }
}

#[test]
fn issuer() {
    use crate::{ends::hears, peer::Pair};
    use rcgen::{BasicConstraints, IsCa};
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "issuer");
    let mut params = crate::names(["localhost"]);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let base = dir.join("ca");
    fs::create_dir(&base).expect("pair");
    crate::save(&base, crate::issue(params, &rcgen::PKCS_ECDSA_P256_SHA256));
    let pair = Pair {
        client: dial(dope_tls::Trust::roots(Some(&base.join("cert"))).expect("roots")),
        server: server(&dir, &["ca"], None).as_ref().clone(),
    };
    assert_eq!(
        hears(&pair),
        ["the certificate is one of an authority, not of a host"]
    );
}

/// a file of one's own takes the place of the roots that browsers know
#[test]
fn alone() {
    use dope_manifold::io::layer::peer::Trust;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "alone");
    issue(&dir, "own", ["own.test"], &rcgen::PKCS_ECDSA_P256_SHA256);
    let count = |ca| match dope_tls::Trust::try_from(&Trust::Full(ca)) {
        Ok(dope_tls::Trust::Full(roots)) => roots.len(),
        _ => 0,
    };
    let (own, _) = pair(&dir, "own");
    assert_eq!(count(Some(&own)), 1);
    assert!(count(None) > 100);
}
