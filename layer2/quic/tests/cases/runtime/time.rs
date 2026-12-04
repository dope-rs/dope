use crate::common::{
    peer::{self, Initial},
    recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
};
use dope::{
    core::{
        driver::route::Id,
        executor::{Build as _, session::Session},
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::options::Options,
    runtime::{endpoint::server, receive},
    wire::packet::version,
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use std::time::Duration;

#[test]
fn bad_domain_drops() {
    let (identity, _) = peer::raw(0x49).expect("raw identity");
    let mut options = Options::default();
    options.security.validation([0x8a; 32]);
    let plan = server::Plan::<0, receive::Adaptive>::new(
        BIND,
        identity.server().expect("server TLS"),
        options,
        ENDPOINT,
    )
    .expect("server plan");
    let settings = Events::settings(8, plan.as_ref()).expect("driver settings");
    let socket = Socket::bind(BIND).expect("client socket");
    socket.nonblock(true);
    let initial = Initial::new(&[0x61; 8], &[0x62; 8], 0)
        .token(&[0x5a; 23])
        .seal(&[0x01])
        .expect("malformed token domain");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let mut events = relay::Events::default();
            let timeout = core
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(2))
                .expect("test deadline");
            let server = plan
                .bind(&mut events, core.driver())
                .expect("server endpoint");
            let remote = server.local_addr();
            Session::run_for(core, server, TIMEOUT, |app| {
                for packet in [initial.as_slice(), &relay::NEGOTIATION] {
                    assert_eq!(
                        socket.send_to(packet, remote).expect("native input"),
                        packet.len()
                    );
                }
                let mut buffer = [0; 2048];
                loop {
                    let mut turn = app.turn(())?;
                    if let Some((server, step)) = turn.step() {
                        assert!(!timeout.is_due(step.now()), "token admission timed out");
                        match socket.recv_from(&mut buffer) {
                            Err(Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("admission barrier");
                                assert_eq!(from, remote);
                                version::Negotiation::decode(&buffer[..len])
                                    .expect("version negotiation follows dropped token");
                                assert!(server.is_empty());
                                assert!(server.handler().created.is_empty());
                                let _ = turn.finish()?;
                                break;
                            }
                        }
                    }
                    turn.wait((), Duration::from_millis(1))?;
                }
                stop.fire().expect("shutdown signal");
                app.run(TIMEOUT).map(|_| ())
            })
            .expect("session retirement")
            .expect("application completion");
            assert!(events.created.is_empty());
            assert!(events.received.is_empty(), "{:?}", events.received);
            assert!(events.diagnostics.is_none(), "{:?}", events.diagnostics);
            assert_eq!(events.certificates, 0);
            assert_eq!(
                events.accepted.len(),
                1,
                "only the processing barrier replies"
            );
            assert!(
                events.socket_failures.is_none(),
                "{:?}",
                events.socket_failures
            );
        },
        |native| native.expect("native driver retirement"),
    );
    teardown.verify().expect("exact receive retirement");
}
