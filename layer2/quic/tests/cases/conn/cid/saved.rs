use crate::common::suite::drive::{Step, WAIT, once, until};
use crate::common::{
    peer::udp,
    protocol,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    suite::peers::{cid::advance, config::Parameters as _, packet, tls::Auth},
};
use dope::core::{driver::route::Id, executor::session};
use dope_quic::{
    conn::life::{options::Options, tls::clients},
    errors,
    proto::param,
    runtime::{
        endpoint::{client, config::Config, owner},
        routing,
    },
    wire::{
        frame,
        packet::{cid, long},
    },
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use rustls::{client::ClientSessionStore as _, pki_types::ServerName};
use std::sync::Arc;

#[test]
fn reuses_opaque_peer_cid() {
    let (config, policy, cache) = protocol::configs::<0x65, 8>().expect("resumption config");
    let name = ServerName::try_from("localhost").expect("server name");
    let auth = clients::Authority::try_new((config, name.clone())).expect("client authority");
    let policy = Arc::new(policy);
    let opaque = cid::Id::try_from([0x63; 9]).expect("opaque CID");
    let socket = Socket::bind(BIND).expect("server socket");
    socket.nonblock(true);
    let addr = socket.local_addr().expect("server address");
    let mut again = None;
    for resumed in [false, true] {
        let options = Options::try_datagram::<1500>().expect("transport options");
        let params = options.params().clone();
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
                            if resumed {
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
                        let mut server = loop {
                            if let Some(wire) =
                                udp::recv(&socket, remote, &mut buf).expect("receive datagram")
                            {
                                let packet = long::Admission::try_new(wire).expect("Initial");
                                assert_eq!(packet.token(), if resumed { &[0x45][..] } else { &[] });
                                let (mut server, _) = packet::accept(
                                    &policy, &params, opaque, None, packet, &socket, remote,
                                )
                                .expect("Initial");
                                server.send(&socket, remote).expect("handshake flight");
                                break server;
                            }
                            advance(app, deadline).expect("QUIC turn");
                        };
                        loop {
                            if let Some(wire) =
                                udp::recv(&socket, remote, &mut buf).expect("receive datagram")
                            {
                                let _ = server
                                    .receive(wire, &socket, remote, None)
                                    .expect("TLS input");
                                server.send(&socket, remote).expect("TLS reply");
                            }
                            let end = app.inspect();
                            assert!(end.handler().errors.is_empty());
                            let (_, _, view) = end.inspect(handle).expect("same connection");
                            if resumed && view.output().lifecycle.state.is_ready() {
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
                            for value in [0x42, 0x45] {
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
                                        ])
                                        .expect("token packet"),
                                )
                                .expect("send datagram");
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
        if !resumed {
            let mut buf = [0; 2048];
            while udp::recv_from(&socket, &mut buf)
                .expect("receive datagram")
                .is_some()
            {}
        }
    }
    assert!(again.is_none());
}
