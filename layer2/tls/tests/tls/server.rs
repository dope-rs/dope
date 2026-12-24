use dope_manifold::io::layer::{self, Server as _};
use rustls::server;

/// makes records of TLS 1.3 alone, as whoever is no part of rustls
struct New;

impl layer::Maker<server::UnbufferedServerConnection> for New {
    type Records = dope_tls::Library;

    fn make(conn: server::UnbufferedServerConnection) -> Result<dope_tls::Library, rustls::Error> {
        dope_tls::Library::make(conn)
    }
}

/// a client that knows this version alone gets through
fn is_met<T: layer::Server<Door = dope_tls::Door>>(
    pair: &dope_test::Cert,
    version: &'static rustls::SupportedProtocolVersion,
) -> bool {
    use crate::{resume::dial, shake};
    let keys = T::read::<()>(&pair.cert, &pair.key).expect("keys");
    let door = T::door(keys).expect("door");
    let trust = dope_tls::Trust::roots(Some(&pair.cert)).expect("roots");
    let client = dial(trust, dope_tls::Client::provider(), version);
    shake(door.as_ref().clone(), client, "localhost").is_ok()
}

#[test]
fn versions() {
    use rustls::version::{TLS12, TLS13};
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "versions");
    let pair = dope_test::Cert::new(&dir).expect("pair");
    for (version, is_new) in [(&TLS12, false), (&TLS13, true)] {
        assert!(is_met::<dope_tls::Rustls>(&pair, version));
        assert_eq!(is_met::<dope_tls::Rustls<New>>(&pair, version), is_new);
    }
}

#[test]
fn refuses() {
    use std::path::Path;
    let file = Path::new("/nowhere/cert");
    let Err(why) = <dope_tls::Rustls>::read::<()>(file, file) else {
        panic!("read")
    };
    let why = why.to_string();
    assert!(why.starts_with("Cannot read /nowhere/cert ("), "{why}");
    let Err(why) = <()>::read::<()>(file, file);
    assert_eq!(why.to_string(), "this server speaks no TLS");
}

/// one door of a worker for listeners that offer different protocols
#[test]
fn sides() {
    use crate::peer::Pair;
    use dope::wake::Bell;
    use dope_tls::Line;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "sides");
    let pair = dope_test::Cert::new(&dir).expect("pair");
    let keys = <dope_tls::Rustls>::read::<()>(&pair.cert, &pair.key).expect("keys");
    let door = <dope_tls::Rustls>::door(keys).expect("door");
    let (bell, line) = (Bell::new().expect("bell"), Line::default());
    let trust = dope_tls::Trust::roots(Some(&pair.cert)).expect("roots");
    let offers = [&b"h2"[..], b"http/1.1"];
    let pair = Pair {
        client: dope_tls::Client::config(trust, &offers, None).expect("client"),
        ..Pair::aes()
    };
    for name in offers {
        use crate::{Accept, Host, Plan};
        let mut host = Host {
            server: Some(<dope_tls::Rustls>::side(&door, &[name], &line)),
            ..pair.host(None)
        };
        let mut row = Accept::new(&mut host, bell.wake(0), 65536, Plan::new(0));
        let mut conn = pair.peer(false);
        row.shake(&mut host, &mut conn);
        assert_eq!(conn.alpn_protocol(), Some(name));
    }
}
