use crate::common::{
    peer::udp,
    protocol,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    suite::{
        mux::dispatch::ReplyEvents,
        peers::{
            cid::{advance, establish, handshake, path_options, server, settle, stream_options},
            packet::{
                bytes,
                frames::{Frames, Item},
            },
        },
    },
};
use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::session,
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::Epoch,
    errors,
    proto::path::Peer,
    runtime::{
        endpoint::{config::Config, server::Plan},
        receive,
    },
    wire::{frame, packet::cid},
};
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::time::Duration;

mod initial;
mod path;
mod registry;
mod saved;

#[test]
fn ack_recycles_cids() {
    let options = stream_options().expect("stream options");
    let (server, mut peer) = server(0x60, &options).expect("native peer");
    let initial = peer.initial().expect("Initial");
    let plan = Plan::<0, receive::Copied>::new(BIND, server, options, ENDPOINT).expect("server");
    let settings = Events::settings(32, plan.as_ref()).expect("endpoint claims");
    let active = Socket::bind(BIND).expect("peer");
    active.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown").split();
    Teardown::new([Id::fixed::<0>()])
        .try_run(Executor(source, settings), |core| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(2))
                .expect("deadline");
            let endpoint = plan
                .bind(ReplyEvents::default(), core.driver())
                .expect("bind");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    let mut received =
                        handshake(app, &mut peer, &active, remote, &initial, deadline)
                            .expect("peer handshake");
                    let handle =
                        establish(app, &mut peer, &active, remote, deadline, &mut received)
                            .expect("established connection");
                    let _ = settle(app, &mut peer, &active, remote, deadline, handle, received)
                        .expect("initial ACK settlement");
                    let mut buffer = [0; 2048];
                    for (sequence, floor, expected, dest) in
                        [(2, 2, 0, 2), (1, 0, 1, 2), (3, 3, 2, 3), (67, 67, 3, 67)]
                    {
                        let notice = protocol::notice(sequence, floor).expect("CID notice");
                        udp::send(&active, remote, &peer.packet(&notice).expect("CID packet"))
                            .expect("send datagram");
                        let mut retired = false;
                        loop {
                            for _ in 0..32 {
                                let Some(packet) = udp::recv(&active, remote, &mut buffer)
                                    .expect("receive datagram")
                                else {
                                    break;
                                };
                                let Some(wire) = peer
                                    .receive(packet, &active, remote, None)
                                    .expect("peer input")
                                else {
                                    continue;
                                };
                                let target: [u8; 8] =
                                    wire[1..9].try_into().expect("destination CID");
                                let opened = peer.open(wire).expect("authenticated output");
                                for item in Frames::new(opened.body()) {
                                    let frame = item.expect("native frame");
                                    if let Item::Retire(sequence) = frame {
                                        assert_eq!(target, [0x59, dest, 0, 0, 0, 0, 0, 0]);
                                        assert_eq!(sequence, expected);
                                        retired = true;
                                    } else {
                                        assert!(matches!(
                                            frame,
                                            Item::Padding
                                                | Item::Ping
                                                | Item::Done
                                                | Item::Ack { .. }
                                                | Item::Crypto { .. }
                                                | Item::NewToken(_)
                                                | Item::NewCid { .. }
                                        ));
                                    }
                                }
                                let ack = peer
                                    .packet(&bytes::ack(opened.number().get()).expect("ACK number"))
                                    .expect("ACK");
                                udp::send(&active, remote, &ack).expect("send datagram");
                            }
                            let end = app.inspect();
                            assert!(end.handler().errors.is_empty());
                            let (_, _, conn) = end.inspect(handle).expect("live connection");
                            assert!(conn.output().lifecycle.state.is_ready());
                            if retired
                                && conn
                                    .output()
                                    .recovery
                                    .packet_journals
                                    .count(Epoch::Application)
                                    == 0
                            {
                                break;
                            }
                            advance(app, deadline).expect("QUIC turn");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session")
                .expect("retirement scenario");
        })
        .expect("retirement")
        .expect("native completion");
}

#[test]
fn challenge_owns_cid() {
    let options = path_options(4).expect("path options");
    let (server, mut peer) = server(0x39, &options).expect("native peer");
    let initial = peer.initial().expect("Initial");
    let plan = Plan::<0, receive::Copied>::new(BIND, server, options, ENDPOINT).expect("server");
    let settings = Events::settings(32, plan.as_ref()).expect("endpoint claims");
    let active = Socket::bind(BIND).expect("peer");
    let probe = Socket::bind(BIND).expect("candidate");
    let third = Socket::bind(([127, 0, 0, 9], 0).into()).expect("third IP");
    for socket in [&active, &probe, &third] {
        socket.nonblock(true);
    }
    let target = probe.local_addr().expect("candidate address");
    let other = third.local_addr().expect("third address");
    let (source, stop) = shutdown::Pair::new().expect("shutdown").split();
    Teardown::new([Id::fixed::<0>()]).try_run(Executor(source, settings), |core| {
        let deadline = core
            .driver_ref()
            .clock()
            .now()
            .try_add(Duration::from_secs(2))
            .expect("deadline");
        let endpoint = plan
            .bind(ReplyEvents::default(), core.driver())
            .expect("bind");
        let remote = endpoint.local_addr();
        session::PROPAGATE.run_for(core, endpoint, TIMEOUT, |app| {
            let mut received = handshake(app, &mut peer, &active, remote, &initial, deadline).expect("peer handshake");
            let handle = establish(app, &mut peer, &active, remote, deadline, &mut received).expect("established connection");
            let mut buffer = [0; 2048];
            let notice = protocol::notice(65, 0).expect("spare CID");
            udp::send(&active, remote, &peer.packet(&notice).expect("spare CID packet")).expect("send datagram");
            loop {
                if let Some(packet) = udp::recv(&active, remote, &mut buffer).expect("receive datagram")
                    && let Some(wire) = peer.receive(packet, &active, remote, None).expect("peer input")
                    && matches!(Frames::new(peer.open(wire).expect("ACK packet").body()).read().expect("native frame"), Some(Item::Ack { largest: 0, .. }))
                { break; }
                advance(app, deadline).expect("QUIC turn");
            }
            let mut frames = [frame::TYPE_PADDING; 1200];
            frames[0] = frame::TYPE_PING;
            udp::send(&probe, remote, &peer.packet(&frames).expect("candidate PING")).expect("send datagram");
            let token = loop {
                if let Some(wire) = udp::recv(&probe, remote, &mut buffer).expect("receive datagram") {
                    assert_eq!(&wire[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                    let packet = peer.open(wire).expect("authenticated challenge");
                    let mut frames = Frames::new(packet.body());
                    let token = match frames.read().expect("native frame") {
                        Some(Item::Challenge(token)) => Some(token),
                        _ => None,
                    }.expect("PATH_CHALLENGE");
                    assert!(frames.all(|item| item.expect("native frame") == Item::Padding));
                    break token;
                }
                advance(app, deadline).expect("QUIC turn");
            };
            assert!(app.inspect().handler().errors.is_empty());
            frames[0] = frame::TYPE_PATH_RESPONSE;
            frames[1..9].copy_from_slice(&token);
            frames[9] = frame::TYPE_PATH_CHALLENGE;
            frames[10..18].copy_from_slice(b"thirdpth");
            udp::send(&third, remote, &peer.packet(&frames).expect("third path")).expect("send datagram");
            while app.inspect().handler().errors.is_empty() { advance(app, deadline).expect("QUIC turn"); }
            let end = app.inspect();
            assert!(matches!(end.handler().errors.as_slice(),
                [errors::Receive::Packet(dope_quic::conn::Error::Path(dope_quic::conn::wire::path::Error::Address(
                    dope_quic::conn::wire::path::Address::Cid { address }
                )))] if address.addr() == other
            ));
            let (_, _, view) = end.inspect(handle).expect("original connection");
            assert!(view.output().lifecycle.state.is_ready());
            assert_eq!(view.path().ingress().peer().map(Peer::addr), Some(target));
            assert!(udp::recv(&third, remote, &mut buffer).expect("receive datagram").is_none());
            stop.fire().expect("shutdown");
            app.run(TIMEOUT).map(|_| ())
        }).expect("session").expect("candidate scenario");
    })
    .expect("retirement")
    .expect("native completion");
}

#[test]
fn accepts_opaque_peer_cids() {
    let options = stream_options().expect("stream options");
    let (server, mut peer) = server(0x60, &options).expect("native peer");
    let initial = peer.initial().expect("Initial");
    let length = u32::try_from(initial.len()).expect("Initial size");
    let plan = Plan::<0, receive::Copied>::new(
        BIND,
        server,
        options,
        Config {
            packet_buffer_bytes: length,
            ..ENDPOINT
        },
    )
    .expect("server");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("claims")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32u32).expect("receive entries"),
            Len::try_from(length).expect("receive length"),
        )))
        .expect("driver");
    let active = Socket::bind(BIND).expect("peer");
    active.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown").split();
    Teardown::new([Id::fixed::<0>()])
        .try_run(Executor(source, settings), |core| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(TIMEOUT)
                .expect("deadline");
            let endpoint = plan
                .bind(ReplyEvents::default(), core.driver())
                .expect("bind");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    let mut received =
                        handshake(app, &mut peer, &active, remote, &initial, deadline)
                            .expect("peer handshake");
                    let handle =
                        establish(app, &mut peer, &active, remote, deadline, &mut received)
                            .expect("established connection");
                    let mut buffer = vec![0; initial.len()];
                    for sequence in 1..=2 {
                        let id = cid::Id::try_from([sequence; 9]).expect("opaque CID");
                        let notice = protocol::notice_with_id(sequence, sequence, id.as_ref_id())
                            .expect("notice");
                        udp::send(&active, remote, &peer.packet(&notice).expect("CID packet"))
                            .expect("send datagram");
                        loop {
                            if let Some(packet) =
                                udp::recv(&active, remote, &mut buffer).expect("receive datagram")
                                && let Some(short) = peer
                                    .receive(packet, &active, remote, None)
                                    .expect("peer input")
                                && short.get(1..10) == Some(id.as_slice())
                            {
                                break;
                            }
                            advance(app, deadline).expect("QUIC turn");
                        }
                        let end = app.inspect();
                        assert!(end.handler().errors.is_empty());
                        assert!(
                            end.inspect(handle)
                                .expect("same connection")
                                .2
                                .output()
                                .lifecycle
                                .state
                                .is_ready()
                        );
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session")
                .expect("opaque CID scenario");
        })
        .expect("retirement")
        .expect("native completion");
}
