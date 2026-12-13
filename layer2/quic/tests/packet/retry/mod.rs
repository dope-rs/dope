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
fn withdraws_queued_initial() {
    use crate::common::suite::{
        mux::version::try_wire,
        peers::{packet, tls},
    };
    use dope::core::driver::settings;
    use dope_quic::{conn::Epoch, runtime::mux::builder, wire::packet::long};
    use dope_test::harness::Executor;
    use std::pin::pin;

    Executor((), settings::Config::default())
        .try_clean::<()>(|core, (), _| {
            let now = core.driver_ref().clock().now();
            let plan = builder::Plan::try_new(2, 8, 16 << 10).expect("router capacity");
            let owner = plan
                .bind(tls::Auth::<0>::default(), None, core.driver())
                .expect("router");
            let mut router = pin!(owner);
            let addr = ([127, 0, 0, 1], 4433).into();
            let auth = tls::client([0x42; 32]).expect("client authority");
            let [client, other] = [(); 2].map(|()| {
                router
                    .as_mut()
                    .connect(now, addr, &auth, Options::default(), &packet::CID)
                    .expect("client")
            });
            let _ = router
                .as_mut()
                .try_output(now)
                .expect("queue both openings");
            let (_, view) = router.state().inspect(client).expect("client");
            let sent = view.output().recovery.packet_journals.count(Epoch::Initial);
            assert!(sent > 0);
            let pto = view.next_timer().expect("Initial PTO");
            let local = view.path().local.cids().next().expect("client CID").1;
            let target = [0x22; 8];
            let mut retry = try_wire(&packet::CID, local, &target, b"token").expect("Retry");
            router
                .as_mut()
                .recv(now, addr, &mut retry)
                .expect("accept Retry");
            let local = retry::Ref::decode(&retry).expect("Retry header").dcid();
            let (_, view) = router.state().inspect(client).expect("retried client");
            assert_eq!(view.output().recovery.packet_journals.flight(), 0);
            let (_, other) = router.state().inspect(other).expect("unrelated client");
            let mut kept = other
                .output()
                .recovery
                .packet_journals
                .count(Epoch::Initial);
            assert!(kept > 0);
            let key = packet::initial_key(&target, rustls::Side::Server).expect("new Initial key");
            let mut next = sent as u64;
            for mut flight in router.as_mut().try_output(now).expect("recovered flight") {
                let initial = long::Admission::try_new(flight.as_mut()).expect("Initial");
                if kept > 0 {
                    assert!(initial.scid() != local);
                    assert_eq!(initial.dcid().into_slice(), &packet::CID);
                    kept -= 1;
                } else {
                    assert!(initial.scid() == local);
                    assert_eq!(initial.dcid().into_slice(), &target);
                    assert_eq!(initial.token(), b"token");
                    let opened =
                        packet::server_initial(initial.into_inner(), &key).expect("new keys");
                    assert_eq!(opened.into_bound().0.get(), next);
                    next += 1;
                }
            }
            assert!(next > sent as u64);
            let (_, view) = router.state().inspect(client).expect("recovered client");
            assert_eq!(view.next_timer(), Some(pto));
        })
        .expect("driver");
}

#[test]
fn reuses_completed_backing() {
    for reset in [false, true] {
        let mut options = Options::default();
        if reset {
            options.security.reset(Some([0x5a; 32]));
        } else {
            options.security.validation = Some(peer::validation([0xa5; 32], true));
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
