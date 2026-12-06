use crate::common::peer::udp::recv;
use crate::common::suite::drive::{Step, wait_for};
use crate::common::{
    peer::{self, Initial},
    recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
};
use dope::{
    core::{driver::route::Id, executor::session::PROPAGATE},
    runtime::shutdown,
};
use dope_quic::{
    conn::life::options::Options,
    runtime::{endpoint::server, receive},
    wire::packet::version,
};
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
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
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor(source, settings), |core| {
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
            PROPAGATE
                .run_for(core, server, TIMEOUT, |app| {
                    for packet in [initial.as_slice(), &relay::NEGOTIATION] {
                        assert_eq!(
                            socket.send_to(packet, remote).expect("native input"),
                            packet.len()
                        );
                    }
                    let mut buffer = [0; 2048];
                    wait_for(app, (), Duration::from_millis(1), |Step(server, step)| {
                        assert!(!timeout.is_due(step.now()), "token admission timed out");
                        if let Some(wire) =
                            recv(&socket, remote, &mut buffer).expect("admission barrier")
                        {
                            version::Negotiation::decode(&*wire)
                                .expect("version negotiation follows dropped token");
                            assert!(server.is_empty());
                            assert!(server.handler().created.is_empty());
                            return true;
                        }
                        false
                    })?;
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
        })
        .expect("native driver retirement")
        .expect("exact receive retirement");
}
