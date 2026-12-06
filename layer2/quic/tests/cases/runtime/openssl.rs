use std::{
    cell::Cell,
    fs, path,
    process::{Command, Stdio},
    time::Duration,
};

use clap::{arg, value_parser};
use dope_test::harness::Executor;
use dope_test::harness::support::file;

use crate::common::{
    recovery,
    retry::{BIND, ENDPOINT},
    suite::openssl::{CERT, Events, KEY},
};
use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::options::Options,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use dope_tls::config::Ext as _;
use rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer};

#[test]
#[ignore = "external: requires OpenSSL with QUIC support"]
fn verified_handshake() {
    let mut args = clap::Command::new("quic-interop")
        .arg(
            arg!([program])
                .env("DOPE_TEST_OPENSSL")
                .default_value("/usr/bin/openssl")
                .value_parser(value_parser!(path::PathBuf)),
        )
        .try_get_matches_from(["quic-interop"])
        .expect("OpenSSL configuration");
    let program = args
        .remove_one::<path::PathBuf>("program")
        .expect("OpenSSL program");
    let program = path::absolute(program).expect("OpenSSL executable path");
    let cleanup = Cell::new(None);
    let root = file::Directory::try_new("quic-openssl", |result| cleanup.set(Some(result)))
        .expect("temporary path");
    fs::write(root.path().join("cert.der"), CERT.as_ref()).expect("peer trust anchor");
    let mut tls = ServerConfig::try_tls13()
        .expect("TLS13 server builder")
        .with_no_client_auth()
        .with_single_cert(vec![CERT], PrivatePkcs8KeyDer::from(KEY).into())
        .expect("server certificate");
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let plan = server::Plan::<0, receive::Copied>::new(BIND, tls, Options::default(), ENDPOINT)
        .expect("server plan");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("server claim")
        .apply_to(Config::driver(settings::Datagram::fixed::<2, 65_535>()))
        .expect("original receive extent");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor(source, settings), |core| {
            let mut events = Events::default();
            let endpoint = plan
                .bind(&mut events, core.driver())
                .expect("QUIC endpoint");
            let mut peer = Command::new(program)
                .args([
                    "s_client",
                    "-quic",
                    "-connect",
                    &endpoint.local_addr().to_string(),
                    "-alpn",
                    "h3",
                    "-CAstore",
                    "cert.der",
                    "-verify_ip",
                    "127.0.0.1",
                    "-verify_return_error",
                    "-brief",
                    "-ign_eof",
                ])
                .current_dir(root.path())
                .stdin(Stdio::null())
                .stdout(fs::File::create(root.path().join("stdout")).expect("peer stdout"))
                .stderr(fs::File::create(root.path().join("stderr")).expect("peer stderr"))
                .spawn()
                .expect("OpenSSL peer");
            let bound: Bound<Span> = Duration::from_secs(10).into();
            session::PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    loop {
                        let detail = fs::read_to_string(root.path().join("stderr"))
                            .expect("peer diagnostic");
                        let mut turn = app.turn(bound).expect("OpenSSL handshake deadline");
                        let verified = if let Some((endpoint, _)) = turn.step() {
                            let events = endpoint.handler();
                            assert!(
                                events.received_error.is_none(),
                                "{:?}",
                                events.received_error
                            );
                            assert!(events.transmitted.is_none(), "{:?}", events.transmitted);
                            assert!(events.receive_error.is_none(), "{:?}", events.receive_error);
                            assert!(events.rejected.is_none(), "{:?}", events.rejected);
                            assert!(events.failed.is_none());
                            if let Some(&handle) = events.established.first()
                                && detail.contains("Verification: OK")
                                && events.sent > 0
                            {
                                let (_, _, conn) =
                                    endpoint.inspect(handle).expect("established connection");
                                assert!(conn.output().cc.metrics().current_mtu() >= 1200);
                                assert_eq!(events.established.len(), 1);
                                assert_eq!(events.certificates, 0);
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                        if verified {
                            let _ = turn.finish().expect("finish verified observations");
                            break;
                        }
                        assert!(
                            peer.try_wait().expect("peer status").is_none(),
                            "OpenSSL exited before verification: {detail}"
                        );
                        turn.wait(bound, Duration::from_millis(2))
                            .expect("OpenSSL receive wait");
                    }
                    if peer.try_wait().expect("peer status").is_none() {
                        peer.kill().expect("stop OpenSSL");
                    }
                    peer.wait().expect("reap OpenSSL");
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session retirement")
                .expect("native application");
            assert!(
                events.received_error.is_none(),
                "{:?}",
                events.received_error
            );
            assert!(events.transmitted.is_none(), "{:?}", events.transmitted);
            assert!(events.receive_error.is_none(), "{:?}", events.receive_error);
            assert!(events.rejected.is_none(), "{:?}", events.rejected);
            assert!(events.failed.is_none());
        })
        .expect("driver retirement")
        .expect("native retirement");
    drop(root);
    cleanup
        .take()
        .expect("directory teardown observed")
        .expect("temporary directory removed");
}
