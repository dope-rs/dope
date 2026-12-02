pub mod common;

use common::{peer, recovery, runtime::relay};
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
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::options::Options,
    runtime::{
        endpoint::{self, server},
        receive,
    },
    wire::{frame, packet::long::retry},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::time::Duration;

#[test]
fn native_control_reuses_backing_after_completion() {
    for reset in [false, true] {
        let options = if reset {
            Options::builder().reset(Some([0x5a; 32])).try_build()
        } else {
            Options::builder().retry([0xa5; 32]).try_build()
        }
        .expect("stateless control options");
        let (identity, _) = peer::raw(if reset { 0x49 } else { 0x39 }).expect("server identity");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            common::retry::BIND,
            identity.server().expect("server TLS"),
            options,
            endpoint::config::Config {
                packet_buffer_bytes: 2048,
                ..common::retry::ENDPOINT
            },
        )
        .expect("native server");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("endpoint claim")
            .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32u32).expect("receive entries"),
                Len::try_from(2048u32).expect("receive extent"),
            )))
            .expect("native receive capacity");
        let socket = Socket::bind(common::retry::BIND).expect("client socket");
        socket.nonblock(true);
        let packet = if reset {
            vec![0x40; 64]
        } else {
            peer::Initial::new(&[0x11; 8], &[0x22; 8], 0)
                .seal(&[frame::TYPE_PING])
                .expect("authenticated Initial")
        };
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
                    let mut relay_events = relay::Events::default();
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    let endpoint = plan
                        .bind(&mut relay_events, core.driver())
                        .expect("server endpoint");
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let mut buffer = [0; 2048];
                        for round in 0..2 {
                            assert_eq!(
                                socket.send_to(&packet, remote).expect("control input"),
                                packet.len(),
                            );
                            let len = loop {
                                match socket.recv_from(&mut buffer) {
                                    Ok((len, from)) => {
                                        assert_eq!(from, remote);
                                        break len;
                                    }
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    Err(error) => panic!("control response: {error:?}"),
                                }
                                let mut turn = app.turn(bound).expect("control output turn");
                                let _ = turn.step();
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("control output wait");
                            };
                            if reset {
                                assert!(len < packet.len());
                            } else {
                                let response =
                                    retry::Ref::decode(&buffer[..len]).expect("Retry response");
                                assert_eq!(response.dcid(), [0x22; 8]);
                            }
                            loop {
                                let mut turn = app.turn(bound).expect("completion turn");
                                if let Some((endpoint, _)) = turn.step() {
                                    let events = endpoint.handler();
                                    assert!(events.created.is_empty());
                                    assert!(events.established.is_empty());
                                    assert!(events.received.is_empty());
                                    assert_eq!(events.diagnostics, 0);
                                    assert_eq!(events.certificates, 0);
                                    assert!(
                                        events.socket_failures.is_none(),
                                        "{:?}",
                                        events.socket_failures
                                    );
                                    assert!(events.settled.len() <= round + 1);
                                    if events.settled.len() == round + 1 {
                                        assert_eq!(events.accepted.len(), round + 1);
                                        assert_eq!(events.accepted[round].0, len);
                                        assert_eq!(events.settled[round].1, len);
                                        if round == 1 {
                                            assert_eq!(events.settled[0].0, events.settled[1].0);
                                        }
                                        let _ = turn.finish().expect("finish completion turn");
                                        break;
                                    }
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("completion wait");
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                    assert!(
                        relay_events.socket_failures.is_none(),
                        "{:?}",
                        relay_events.socket_failures
                    );
                    assert!(
                        relay_events.received.is_empty(),
                        "{:?}",
                        relay_events.received
                    );
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("endpoint retirement");
    }
}
