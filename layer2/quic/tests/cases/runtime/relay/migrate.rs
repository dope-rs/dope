use crate::common::{
    peer::{raw, udp},
    protocol, recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::relay,
    suite::peers::packet::{
        self,
        frames::{Frames, Item},
    },
};
use dope::{
    core::{
        driver::route::Id,
        executor::{
            drive::clock::{Bound, Span},
            session::PROPAGATE,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::{accept, options::Options, tls::servers},
    proto::{param, path::Peer},
    runtime::{
        endpoint::{self, config::Config, owner::pool},
        receive, routing,
    },
    security::relay::{Key, Ticket},
    wire::{frame, packet::cid},
};
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use dope_tls::config::keys::Identity;
use std::{num::NonZero, time::Duration};

#[test]
fn validates_ticket_change() {
    let params = param::Set::builder()
        .udp_max(1200)
        .datagram(Some(1200))
        .try_build()
        .expect("transport parameters");
    let options = Options::try_from(params.clone()).expect("connection options");
    let (identity, public) = raw(0x5a).expect("server identity");
    let mut client =
        packet::Session::try_new(Identity::client(public).expect("client TLS"), &params)
            .expect("wire peer");
    let auth = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = servers::Pool::new(auth, NonZero::<usize>::MIN);
    let bind = routing::Single::new(BIND);
    let plan = endpoint::Plan::<0, receive::Adaptive>::single(
        Config {
            outgoing_capacity: 1,
            outgoing_bytes_capacity: 1200,
            packet_buffer_bytes: 1500,
            ..ENDPOINT
        },
        &bind,
    )
    .expect("relay endpoint plan");
    let settings = Events::settings(32, &plan).expect("native resources");
    let socket = Socket::bind(BIND).expect("relay socket");
    socket.nonblock(true);
    let physical = socket.local_addr().expect("relay address");
    let key = Key::try_new().expect("ticket key");
    let original = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    let spare = [0x65; 8];
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();

    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor(source, settings), |core| {
            let mut events = relay::Events::default();
            let timeout = core
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(2))
                .expect("deadline");
            let server = pool::Binding::new(&pool)
                .bind_single(bind, &mut events, plan, core.driver())
                .expect("relay endpoint");
            let remote = server.local_addr();
            relay::send(
                &socket,
                remote,
                Some(original),
                &client.initial().expect("Initial"),
            )
            .expect("initial relay input");
            let bound: Bound<Span> = TIMEOUT.into();
            PROPAGATE
                .run_for(core, server, TIMEOUT, |app| {
                    let mut phase = 0;
                    let mut nonces = [None; 2];
                    let mut seen = false;
                    'migration: loop {
                        let mut turn = app.turn(bound)?;
                        'pending: {
                            let Some((mut server, step)) = turn.step() else {
                                break 'pending;
                            };
                            assert!(
                                !timeout.is_due(step.now()),
                                "ticket migration timed out in phase {}",
                                phase
                            );
                            let mut buffer = [0; 2048];
                            while let Some(wire) =
                                udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                            {
                                assert!(
                                    wire.len() > Ticket::LEN && wire.len() <= 1200 + Ticket::LEN
                                );
                                let (prefix, inner) = wire.split_at_mut(Ticket::LEN);
                                assert!(
                                    prefix == original.as_bytes() || prefix == changed.as_bytes()
                                );
                                let previous = prefix == original.as_bytes();
                                let Some(packet) = client
                                    .receive(inner, &socket, remote, Some(original))
                                    .expect("native framed output")
                                else {
                                    assert!(previous, "handshake stays on the original route");
                                    continue;
                                };
                                assert_eq!(
                                    &packet[1..1 + packet::CID.len()],
                                    if previous { &packet::CID } else { &spare },
                                    "each full route retains its own destination CID"
                                );
                                let packet = client.open(packet).expect("native framed output");
                                for item in Frames::new(packet.body()) {
                                    let frame = item.expect("native frame");
                                    match frame {
                                        Item::Challenge(nonce) => {
                                            assert!(phase >= 2);
                                            nonces[usize::from(!previous)] = Some(nonce);
                                        }
                                        Item::Datagram(data) => {
                                            assert_eq!(phase, 4);
                                            assert_eq!(prefix, changed.as_bytes());
                                            assert_eq!(data, b"migrated");
                                            seen = true;
                                        }
                                        other => assert!(
                                            matches!(
                                                other,
                                                Item::Padding
                                                    | Item::Ping
                                                    | Item::Done
                                                    | Item::Ack { .. }
                                                    | Item::Crypto { .. }
                                                    | Item::NewToken(_)
                                                    | Item::NewCid { .. }
                                                    | Item::Retire(_)
                                                    | Item::Response(_)
                                            ),
                                            "unexpected relay frame {other:?}"
                                        ),
                                    }
                                }
                            }
                            if phase == 0 {
                                let packet = match client.finish(None) {
                                    Err(packet::Error::NotDone) => break 'pending,
                                    result => result.expect("handshake finish"),
                                };
                                relay::send(&socket, remote, Some(original), &packet)
                                    .expect("handshake finish");
                                phase = 1;
                            }
                            let Some(&handle) = server.handler().established.first() else {
                                break 'pending;
                            };
                            let active = server
                                .inspect(handle)
                                .expect("live connection route")
                                .2
                                .path()
                                .ingress()
                                .peer();
                            if phase == 1 {
                                assert_eq!(active, Some(Peer::relayed(physical, original)));
                                let notice = protocol::notice_with_id(
                                    1,
                                    0,
                                    cid::Ref::new(&spare).expect("spare CID"),
                                )
                                .expect("spare CID announcement");
                                let packet = client.packet(&notice).expect("spare CID packet");
                                relay::send(&socket, remote, Some(original), &packet)
                                    .expect("spare CID on the original route");
                                let mut frames = [0; 500];
                                frames[0] = frame::TYPE_PING;
                                let packet =
                                    client.packet(&frames).expect("non-probing 1RTT packet");
                                assert_eq!(packet[0] & 0x80, 0);
                                relay::send(&socket, remote, Some(changed), &packet)
                                    .expect("changed ticket input");
                                phase = 2;
                            } else if phase == 2 {
                                assert_eq!(
                                    active,
                                    Some(Peer::relayed(physical, original)),
                                    "unvalidated ticket must not become active"
                                );
                                if let [Some(previous), Some(spare)] = nonces {
                                    assert_ne!(previous, spare, "independent path nonces");
                                    for (ticket, data) in [(original, previous), (changed, spare)] {
                                        let mut frames = [0; 500];
                                        frames[0] = frame::TYPE_PATH_RESPONSE;
                                        frames[1..9].copy_from_slice(&data);
                                        let packet =
                                            client.packet(&frames).expect("1RTT path response");
                                        relay::send(&socket, remote, Some(ticket), &packet)
                                            .expect("response on its challenged route");
                                    }
                                    phase = 3;
                                }
                            } else if phase == 3 && active == Some(Peer::relayed(physical, changed))
                            {
                                server
                                    .connections(step.now())
                                    .try_datagram(handle, b"migrated".to_vec())
                                    .expect("application output");
                                phase = 4;
                            }
                            if seen {
                                assert_eq!(active, Some(Peer::relayed(physical, changed)));
                                assert_eq!(server.handler().created.len(), 1);
                                assert_eq!(server.handler().certificates, 0);
                                stop.fire().expect("shutdown");
                                let _ = turn.finish()?;
                                break 'migration;
                            }
                        }
                        turn.wait(bound, Duration::ZERO)?;
                    }

                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session retirement")
                .expect("native application");
            assert!(
                events.socket_failures.is_none(),
                "{:?}",
                events.socket_failures
            );
            assert!(events.received.is_empty(), "{:?}", events.received);
        })
        .expect("driver retirement")
        .expect("native retirement");
}
