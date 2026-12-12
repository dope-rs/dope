use crate::common::peer::udp;
use crate::common::suite::drive::{Step, WAIT, wait_for};
mod token;

use crate::common::retry::{BIND, ENDPOINT, Events};

use crate::common::{peer, recovery, runtime::relay};
use dope::core::{
    driver::route::Id,
    executor::{
        drive::clock::{Bound, Span},
        session,
    },
};
use dope_quic::{
    conn::life::options::Options,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    wire::{frame, packet::long::retry},
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::time::Duration;

#[test]
fn reuses_completed_backing() {
    for reset in [false, true] {
        let mut options = Options::default();
        if reset {
            options.security.reset(Some([0x5a; 32]));
        } else {
            options.security.retry([0xa5; 32]);
        }
        let (identity, _) = peer::raw(if reset { 0x49 } else { 0x39 }).expect("server identity");
        let plan = server::Plan::<0, receive::Adaptive>::new(
            BIND,
            identity.server().expect("server TLS"),
            options,
            Config {
                packet_buffer_bytes: 2048,
                ..ENDPOINT
            },
        )
        .expect("native server");
        let settings = Events::settings(32, plan.as_ref()).expect("native receive capacity");
        let socket = Socket::bind(BIND).expect("client socket");
        socket.nonblock(true);
        let packet = if reset {
            vec![0x40; 64]
        } else {
            peer::Initial::new(&[0x11; 8], &[0x22; 8], 0)
                .seal(&[frame::TYPE_PING])
                .expect("authenticated Initial")
        };
        recovery::Teardown::new([Id::fixed::<0>()])
            .try_drive(settings, |core, stop, [d0], seeds| {
                let mut events = relay::Events::default();
                let bound: Bound<Span> = Duration::from_secs(2).into();
                let endpoint = plan
                    .bind(&mut events, core.driver(), seeds.0, d0)
                    .expect("server endpoint");
                let remote = endpoint.local_addr();
                session::PROPAGATE
                    .run(core, endpoint, TIMEOUT, |app| {
                        let mut buffer = [0; 2048];
                        for round in 0..2 {
                            udp::send(&socket, remote, &packet).expect("control input");
                            let len = loop {
                                if let Some(wire) = udp::recv(&socket, remote, &mut buffer)
                                    .expect("control response")
                                {
                                    break wire.len();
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
                                assert_eq!(response.dcid().into_slice(), &[0x22; 8]);
                            }
                            wait_for(app, bound, WAIT, |Step(endpoint, _)| {
                                let events = endpoint.handler();
                                assert!(events.created.is_empty());
                                assert!(events.established.is_empty());
                                assert!(events.received.is_empty());
                                assert!(events.diagnostics.is_none());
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
                                    return true;
                                }
                                false
                            })
                            .expect("completion");
                        }
                        recovery::Teardown::try_finish(app, stop)
                    })
                    .expect("native retirement")
                    .expect("application");
                assert!(
                    events.socket_failures.is_none(),
                    "{:?}",
                    events.socket_failures
                );
                assert!(events.received.is_empty(), "{:?}", events.received);
            })
            .expect("QUIC driver and receive retirement");
    }
}
