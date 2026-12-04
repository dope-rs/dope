use crate::common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events},
    suite::mux::{install::Counter, version},
};
use dope::{
    core::{
        driver::route::Id,
        executor::{
            Build as _,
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
    wire::packet::QUIC_V1,
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use std::time::Duration;

#[test]
fn routes_initial_dcids() {
    let dcid = [0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04];
    let scid = [0xaa, 0xbb, 0xcc, 0xdd];
    let inputs = [
        (&[0x31; 7][..], &[0x42; 4][..], 0usize),
        (&dcid[..], &scid[..], 1),
        (&dcid[..], &scid[..], 1),
        (&[2; 8][..], &[9, 9][..], 2),
    ];
    for (secret, inputs) in [(None, &inputs[..]), (Some([0xa1; 32]), &inputs[..1])] {
        let mut options = Options::default();
        if let Some(secret) = secret {
            options.security.retry(secret);
        }
        let (identity, _) = peer::raw(0x74).expect("server identity");
        let plan = server::Plan::<0, receive::Copied>::new(
            BIND,
            identity.server().expect("server TLS"),
            options,
            Config {
                max_conns: 2,
                packet_buffer_bytes: 2048,
                ..ENDPOINT
            },
        )
        .expect("server plan");
        let settings = Events::settings(32, plan.as_ref()).expect("endpoint claim");
        let socket = Socket::bind(BIND).expect("client socket");
        socket.nonblock(true);
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut events = Counter::default();
                let endpoint = plan
                    .bind(&mut events, core.driver())
                    .expect("server endpoint");
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let mut buffer = [0; 2048];
                    for (number, &(dcid, scid, count)) in inputs.iter().enumerate() {
                        let packet = peer::Initial::new(dcid, scid, number as u64)
                            .seal(&[0])
                            .expect("authenticated Initial");
                        let marker = [number as u8, 0xa7];
                        let request = version::unsupported(&[0x71; 8], &marker, 1200);
                        let mut expected = version::negotiation(&marker, &[0x71; 8], &[QUIC_V1]);
                        expected[0] = 0xc0;
                        for wire in [&packet, &request] {
                            assert_eq!(
                                socket.send_to(wire, remote).expect("ordered Initial input"),
                                wire.len(),
                            );
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("Initial admission turn");
                            if let Some((endpoint, _)) = turn.step() {
                                match socket.recv_from(&mut buffer) {
                                    Err(Error::Syscall(error)) if error.is_block() => {}
                                    response => {
                                        let (len, from) = response.expect("negotiation response");
                                        assert_eq!(from, remote);
                                        assert_eq!(&buffer[..len], expected);
                                        assert_eq!(endpoint.len(), count);
                                        assert_eq!(endpoint.handler().created, count);
                                        assert!(
                                            endpoint.handler().received.is_none(),
                                            "{:?}",
                                            endpoint.handler().received,
                                        );
                                        let _ = turn.finish().expect("Initial settlement");
                                        break;
                                    }
                                }
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("Initial admission wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
                assert!(events.received.is_none(), "{:?}", events.received);
            },
            |native| native.expect("driver retirement"),
        );
        teardown.verify().expect("endpoint retirement");
    }
}
