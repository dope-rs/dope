use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, until, wait_for};
use crate::common::{
    peer::udp,
    protocol,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    suite::{
        mux::version::try_wire,
        peers::{Authority, cid::advance, config::Parameters as _, packet, tls::Auth},
    },
};
use dope::core::{driver::route::Id, executor::session};
use dope_quic::{
    conn::{
        self,
        life::{options::Options, tls::clients},
        stream::SendOutcome,
    },
    errors,
    proto::param,
    runtime::{
        endpoint::{client, config::Config, owner},
        routing,
    },
    security::crypto::Key,
    stream::send,
    wire::{
        frame,
        packet::{cid, long},
    },
};
use dope_test::{
    alloc::Tracker,
    harness::{peer::udp::Socket, scenario::TIMEOUT},
};
use rustls::{HandshakeKind, client::ClientSessionStore as _, pki_types::ServerName};
use std::{iter, sync::Arc};

#[test]
fn reuses_opaque_peer_cid() {
    let (config, mut policy, cache) = protocol::configs::<0x65, 8>().expect("resumption config");
    policy.send_tls13_tickets = 3;
    let name = ServerName::try_from("localhost").expect("server name");
    let auth = clients::Authority::try_new((config, name.clone())).expect("client authority");
    let policy = Arc::new(policy);
    let opaque = cid::Id::try_from([0x63; 9]).expect("opaque CID");
    let socket = Socket::bind(BIND).expect("server socket");
    socket.nonblock(true);
    let addr = socket.local_addr().expect("server address");
    let mut again = None;
    let temp = cid::Id::try_from([0x63; 10]).expect("temporary CID");
    let wrong = cid::Id::try_from([0x64; 10]).expect("other shard");
    let routes = [
        (opaque, opaque),
        (temp, opaque),
        (wrong, opaque),
        (temp, temp),
    ];
    let params = Authority::params().expect("server stream credit");
    let mut pinned = Vec::with_capacity(routes.len());
    for (token, retry) in [(&[][..], None), (&[0x45], None)]
        .into_iter()
        .chain(routes.map(|ids| (&[0x33, 0x34, 0x35][..], Some(ids))))
    {
        let resumed = !token.is_empty();
        let options = Options::try_datagram::<1500>().expect("transport options");
        let early = retry == Some((temp, opaque));
        let plan = client::Plan::<0>::new(
            BIND,
            Config {
                packet_buffer_bytes: 2048,
                ..ENDPOINT
            },
        )
        .expect("client");
        let settings = Events::settings(32, plan.as_ref()).expect("claims");
        Teardown::new([Id::fixed::<0>()])
            .try_drive(settings, |core, stop, [d0], seeds| {
                let deadline = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(TIMEOUT)
                    .expect("deadline");
                let endpoint = plan
                    .bind::<_, owner::Owned>(Auth::default(), core.driver(), seeds.0, d0)
                    .expect("bind");
                let remote = endpoint.local_addr();
                session::PROPAGATE
                    .run(core, endpoint, TIMEOUT, |app| {
                        let handle = once(app, (), WAIT, |Step(mut end, step)| {
                            let now = step.now();
                            if retry.is_some() {
                                end.reconnect(
                                    now,
                                    options,
                                    pinned.pop().expect("pinned owner"),
                                    routing::Shard::from_index(0x63),
                                )
                                .map_err(|failure| failure.into_parts().0)
                                .expect("pinned reconnect")
                            } else if resumed {
                                let saved = again.take().expect("saved connection");
                                let saved = end
                                    .reconnect(
                                        now,
                                        Options::try_datagram::<1500>().expect("transport options"),
                                        saved,
                                        routing::Shard::from_index(0x64),
                                    )
                                    .err()
                                    .and_then(|failure| {
                                        assert!(matches!(
                                            failure.error(),
                                            errors::Connect::InvalidConfig
                                        ));
                                        failure.into_parts().1
                                    })
                                    .expect("wrong shard returns the same owner");
                                let handle = end
                                    .reconnect(now, options, saved, routing::Plain)
                                    .map_err(|failure| failure.into_parts().0)
                                    .expect("plain reconnect");
                                assert!(
                                    end.inspect(handle)
                                        .expect("reconnect")
                                        .2
                                        .peer()
                                        .transport_params
                                        .as_ref()
                                        .is_some()
                                );
                                handle
                            } else {
                                end.connect(now, addr, &auth, options, packet::CID.to_vec())
                                    .expect("plain connection")
                            }
                        })
                        .expect("connect");
                        let mut buf = [0; 2048];
                        let mut original = None;
                        let server = loop {
                            if let Some(wire) =
                                udp::recv(&socket, remote, &mut buf).expect("receive datagram")
                            {
                                let packet = long::Admission::try_new(wire).expect("Initial");
                                let server = if let Some((issued, peer)) = retry {
                                    if packet.token() == token {
                                        if original.is_none() {
                                            let dcid = packet.dcid().into_owned();
                                            let scid = packet.scid().into_owned();
                                            assert_eq!(dcid[0], 0x63);
                                            let reply = try_wire(&dcid, &scid, &issued, b"retry")
                                                .expect("pinned Retry");
                                            udp::send(&socket, remote, &reply).expect("send Retry");
                                            if issued == wrong {
                                                break None;
                                            }
                                            original = Some((dcid, scid));
                                        }
                                        continue;
                                    }
                                    let (original, scid) = original.as_ref().expect("Retry sent");
                                    assert_eq!(packet.token(), b"retry");
                                    assert_eq!(packet.scid().into_slice(), scid.as_slice());
                                    assert_eq!(packet.dcid().into_slice(), issued.as_slice());
                                    let mut encoded = Vec::new();
                                    params
                                        .bind_server(&peer, original, Some(&issued), None)
                                        .encode(&mut encoded)
                                        .expect("Retry parameters");
                                    let mut server = packet::Session::try_server(
                                        policy.clone(),
                                        peer,
                                        issued,
                                        encoded,
                                    )
                                    .expect("pinned server");
                                    let _ = server
                                        .read_initial(packet, &socket, remote, None)
                                        .expect("retried Initial");
                                    if peer == temp {
                                        break None;
                                    }
                                    server
                                } else {
                                    assert_eq!(packet.token(), token);
                                    packet::accept(
                                        &policy, &params, opaque, None, packet, &socket, remote,
                                    )
                                    .expect("Initial")
                                    .0
                                };
                                break Some(server);
                            }
                            advance(app, deadline).expect("QUIC turn");
                        };
                        let Some(mut server) = server else {
                            wait_for(app, (), WAIT, |Step(end, step)| {
                                assert!(!deadline.is_due(step.now()));
                                !end.handler().errors.is_empty()
                            })
                            .expect("CID rejection");
                            let end = app.inspect();
                            assert!(matches!(
                                end.handler().errors.as_slice(),
                                [errors::Receive::Packet(conn::Error::ProtocolViolation)]
                            ));
                            assert!(end.handler().ready.is_none());
                            return Teardown::try_finish(app, stop);
                        };
                        let mut taken = 0;
                        if early {
                            once(app, (), WAIT, |Step(mut end, step)| {
                                assert_live(end.connections(step.now()), handle, |mut conn| {
                                    let stream = conn.sender().open_bidi().expect("cached credit");
                                    assert!(matches!(
                                        conn.sender().try_send(
                                            stream.send(),
                                            send::Buffer::Owned(b"lane".to_vec())
                                        ),
                                        SendOutcome::Accepted
                                    ));
                                });
                            })
                            .expect("early stream");
                        } else {
                            server.send(&socket, remote).expect("handshake flight");
                        }
                        loop {
                            if let Some(wire) =
                                udp::recv(&socket, remote, &mut buf).expect("receive datagram")
                            {
                                if early && wire[0] & 0xf0 == 0xd0 {
                                    let keys = server.tls.zero_rtt_keys().expect("resumed keys");
                                    let key = Key::try_new(keys).expect("early read key");
                                    server
                                        .read_early(wire, &key, b"lane", &mut taken)
                                        .expect("retried early stream");
                                    assert_eq!(taken, 4);
                                } else {
                                    let _ = server
                                        .receive(wire, &socket, remote, None)
                                        .expect("TLS input");
                                }
                                if !early || taken != 0 {
                                    server.send(&socket, remote).expect("TLS reply");
                                }
                            }
                            let end = app.inspect();
                            assert!(end.handler().errors.is_empty());
                            let (_, _, view) = end.inspect(handle).expect("same connection");
                            if resumed && view.output().lifecycle.state.is_ready() {
                                assert_eq!(
                                    server.tls.handshake_kind(),
                                    Some(HandshakeKind::Resumed)
                                );
                                assert!(view.tls().peer.is_early());
                                break;
                            }
                            if !resumed && view.output().lifecycle.handshake_confirmed {
                                break;
                            }
                            advance(app, deadline).expect("QUIC turn");
                        }
                        if !resumed {
                            let ticket = cache.take_tls13_ticket(&name).expect("ticket");
                            assert_eq!(ticket.max_early_data_size(), u32::MAX);
                            let cached = param::Codec::decode(&ticket.quic_params())
                                .expect("cached parameters");
                            assert_eq!(
                                cached.identity().initial().map(cid::Id::as_slice),
                                Some(opaque.as_slice())
                            );
                            cache.insert_tls13_ticket(name.clone(), ticket);
                            for value in iter::repeat_n(0x42, routes.len()).chain([0x45]) {
                                udp::send(
                                    &socket,
                                    remote,
                                    &server
                                        .packet(&[
                                            frame::TYPE_NEW_TOKEN,
                                            2,
                                            0x31,
                                            0x32,
                                            frame::TYPE_NEW_TOKEN,
                                            1,
                                            value,
                                            frame::TYPE_NEW_TOKEN,
                                            3,
                                            0x33,
                                            0x34,
                                            0x35,
                                        ])
                                        .expect("token packet"),
                                )
                                .expect("send datagram");
                                if value == 0x45 {
                                    let failed = Tracker::fail_after(1, || {
                                        until(app, (), WAIT, |Step(end, step)| {
                                            assert!(!deadline.is_due(step.now()));
                                            end.handler().token_failed
                                        })
                                    })
                                    .expect("token allocation");
                                    assert_eq!(failed.get(), 3);
                                }
                                until(app, (), WAIT, |Step(mut end, step)| {
                                    let now = step.now();
                                    assert!(!deadline.is_due(now));
                                    assert!(end.handler().errors.is_empty());
                                    let saved = end
                                        .connections(now)
                                        .run(handle, |conn| {
                                            conn.expect("live connection").1.try_saved()
                                        })
                                        .expect("save");
                                    let saved = saved?;
                                    if value == 0x45 {
                                        again = end
                                            .reconnect(
                                                now,
                                                Options::try_datagram::<1500>()
                                                    .expect("transport options"),
                                                saved,
                                                routing::Plain,
                                            )
                                            .err()
                                            .and_then(|failure| {
                                                assert!(matches!(
                                                    failure.error(),
                                                    errors::Connect::Capacity
                                                ));
                                                failure.into_parts().1
                                            });
                                        assert!(
                                            again.is_some(),
                                            "occupied client returns its owner"
                                        );
                                    } else {
                                        pinned.push(saved);
                                    }
                                    Some(())
                                })
                                .expect("save");
                            }
                        }
                        Teardown::try_finish(app, stop)
                    })
                    .expect("session")
                    .expect("reconnect scenario");
            })
            .expect("QUIC driver and receive retirement");
        let mut buf = [0; 2048];
        while udp::recv_from(&socket, &mut buf)
            .expect("receive datagram")
            .is_some()
        {}
    }
    assert!(again.is_none() && pinned.is_empty());
}
