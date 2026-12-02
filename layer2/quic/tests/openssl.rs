use std::{
    cell::Cell,
    env, fs,
    process::{Command, Stdio},
    time::Duration,
};

use dope_test::harness::support::file;

pub mod common;
use common::{
    recovery,
    retry::{BIND, ENDPOINT},
    suite::openssl::{COMMANDS, Events, Identity},
};
use dope::{
    core::{
        driver::{
            life::domain,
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

#[test]
#[ignore = "external: requires OpenSSL with QUIC support"]
fn verified_handshake() {
    let base = env::temp_dir();
    let cleanup = Cell::new(None);
    let root = file::Directory::try_with(&base, "quic-openssl", |result| cleanup.set(Some(result)))
        .expect("temporary path");
    for args in COMMANDS {
        let output = Command::new("openssl")
            .args(args)
            .current_dir(root.path())
            .output()
            .expect("OpenSSL certificate command");
        assert!(output.status.success(), "{args:?}: {output:?}");
    }
    let identity = Identity {
        key: fs::read(root.path().join("key.der")).expect("DER private key"),
        chain: [fs::read(root.path().join("cert.der")).expect("DER certificate")],
    };
    let plan = server::Plan::<0, receive::Copied>::new(
        BIND,
        identity.server().expect("server TLS"),
        Options::default(),
        ENDPOINT,
    )
    .expect("server plan");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("server claim")
        .apply_to(Config::driver(settings::Datagram::fixed::<2, 65_535>()))
        .expect("original receive extent");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let mut events = Events::default();
                let endpoint = plan
                    .bind(&mut events, core.driver())
                    .expect("QUIC endpoint");
                let mut peer = Command::new("openssl")
                    .args([
                        "s_client",
                        "-quic",
                        "-connect",
                        &endpoint.local_addr().to_string(),
                        "-alpn",
                        "h3",
                        "-CAfile",
                        "cert.pem",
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
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    loop {
                        let diagnostic = fs::read_to_string(root.path().join("stderr"))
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
                                && diagnostic.contains("Verification: OK")
                                && events.received > 0
                                && events.sent > 0
                            {
                                let (_, _, conn) =
                                    endpoint.inspect(handle).expect("established connection");
                                assert!(conn.mtu() >= 1200);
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
                            "OpenSSL exited before verification: {diagnostic}"
                        );
                        turn.wait(bound, Duration::from_millis(2))
                            .expect("OpenSSL receive wait");
                    }
                    if peer.try_wait().expect("peer status").is_none() {
                        peer.kill().expect("stop OpenSSL");
                    }
                    peer.wait().expect("reap OpenSSL");
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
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
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("native retirement");
    drop(root);
    cleanup
        .take()
        .expect("directory teardown observed")
        .expect("temporary directory removed");
}
