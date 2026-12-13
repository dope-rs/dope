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
            path::bind_alt,
        },
    },
};
use dope::core::{driver::route::Id, executor::session, io::datagram::payload::Len};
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
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::time::Duration;

mod initial;
mod path;
mod registry;

#[test]
fn hash_rotation() {
    use crate::common::{
        routes,
        suite::drive::{Step, WAIT, once, until},
    };
    use dope::{
        core::driver::schedule::clock::{Check, Deadline},
        runtime::shutdown,
    };
    use dope_quic::{proto::cid::Rotation, runtime::routing};
    use dope_test::harness::Executor;
    use o3::mem::raw::Storage;
    use std::num::NonZero;

    let group =
        routing::Group::bind(BIND, routing::Count::MIN, routing::Direct).expect("hash group");
    let mut sockets = Storage::new(());
    let binding = group
        .bindings(sockets.clear())
        .next()
        .expect("group socket");
    let options = path_options(2).expect("active CID pair");
    let (server, mut peer) = server(0x63, &options).expect("native peer");
    let initial = peer.initial().expect("Initial");
    let config = Config {
        cid_rotation: Rotation::try_periodic(TIMEOUT, NonZero::<u16>::MIN)
            .expect("rotation period"),
        ..ENDPOINT
    };
    let plan = Plan::<0, receive::Copied>::new(binding, server, options, config).expect("server");
    let settings = Events::settings(32, plan.as_ref()).expect("endpoint claims");
    let active = Socket::bind(BIND).expect("peer");
    active.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown").split();
    let mut teardown = Teardown::new([Id::fixed::<0>()]);
    Executor(source, settings)
        .try_run(&mut teardown, |core, domains, seed| {
            let endpoint = plan
                .bind(
                    ReplyEvents::default(),
                    core.driver(),
                    routes(seed).0,
                    domains,
                )
                .expect("group endpoint");
            let remote = endpoint.local_addr();
            let now = core.driver_ref().clock().now();
            let due = now.try_add(TIMEOUT).expect("rotation deadline");
            session::PROPAGATE
                .run(core, endpoint, (Deadline::from(now), TIMEOUT), |app| {
                    handshake(app, &mut peer, &active, remote, &initial, due)
                        .expect("peer handshake");
                    let start = once(app, (), WAIT, |Step(_, step)| Deadline::from(step.now()))
                        .expect("establishment turn");
                    let limit = Check::new(due, "rotation deadline");
                    let mut ids = [[0; routing::ENTROPY_LEN]; 3];
                    ids[0] = peer
                        .target
                        .as_slice()
                        .try_into()
                        .expect("Initial CID width");
                    let mut buffer = [0; 2048];
                    for (idx, at) in [start, due].into_iter().enumerate() {
                        let id = until(app, at, Duration::ZERO, |Step(end, _)| {
                            limit.check().expect("CID flight");
                            let packet =
                                udp::recv(&active, remote, &mut buffer).expect("datagram")?;
                            let wire = peer
                                .receive(packet, &active, remote, None)
                                .expect("peer input")?;
                            let (number, body) =
                                peer.open(wire).expect("authenticated output").into_bound();
                            let mut next = None;
                            for item in Frames::new(body.as_slice()) {
                                if let Item::NewCid {
                                    sequence,
                                    prior,
                                    id,
                                    ..
                                } = item.expect("frame")
                                    && sequence == idx as u64 + 1
                                {
                                    assert_eq!(prior, idx as u64);
                                    let handle = end.handler().ready.expect("established handle");
                                    let (_, _, view) = end.inspect(handle).expect("live owner");
                                    assert!(
                                        view.path()
                                            .local
                                            .cids()
                                            .any(|(n, bytes)| n.get() == sequence && bytes == id)
                                    );
                                    next = Some(id.try_into().expect("advertised CID width"));
                                }
                            }
                            let ack = bytes::ack(number.get()).expect("ACK number");
                            udp::send(&active, remote, &peer.packet(&ack).expect("ACK"))
                                .expect("send ACK");
                            next
                        })
                        .expect("CID publication");
                        assert!(!ids[..=idx].contains(&id));
                        ids[idx + 1] = id;
                    }
                })
                .expect("session retirement");
            stop.fire().expect("shutdown");
        })
        .expect("driver retirement");
    teardown.verify().expect("receive retirement");
}

#[test]
fn ack_recycles_cids() {
    let options = stream_options().expect("stream options");
    let (server, mut peer) = server(0x60, &options).expect("native peer");
    let initial = peer.initial().expect("Initial");
    let plan = Plan::<0, receive::Copied>::new(BIND, server, options, ENDPOINT).expect("server");
    let settings = Events::settings(32, plan.as_ref()).expect("endpoint claims");
    let active = Socket::bind(BIND).expect("peer");
    active.nonblock(true);
    Teardown::new([Id::fixed::<0>()])
        .try_drive(settings, |core, stop, [d0], seeds| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(2))
                .expect("deadline");
            let endpoint = plan
                .bind(ReplyEvents::default(), core.driver(), seeds.0, d0)
                .expect("bind");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run(core, endpoint, TIMEOUT, |app| {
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
                                let (number, body) =
                                    peer.open(wire).expect("authenticated output").into_bound();
                                for item in Frames::new(body.as_slice()) {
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
                                    .packet(&bytes::ack(number.get()).expect("ACK number"))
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
                    Teardown::try_finish(app, stop)
                })
                .expect("session")
                .expect("retirement scenario");
        })
        .expect("QUIC driver and receive retirement");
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
    let third = bind_alt().expect("third socket");
    for socket in [&active, &probe, &third] {
        socket.nonblock(true);
    }
    let target = probe.local_addr().expect("candidate address");
    let other = third.local_addr().expect("third address");
    Teardown::new([Id::fixed::<0>()]).try_drive(settings, |core, stop, [d0], seeds| {
        let deadline = core
            .driver_ref()
            .clock()
            .now()
            .try_add(Duration::from_secs(2))
            .expect("deadline");
        let endpoint = plan
            .bind(ReplyEvents::default(), core.driver(), seeds.0, d0)
            .expect("bind");
        let remote = endpoint.local_addr();
        session::PROPAGATE.run(core, endpoint, TIMEOUT, |app| {
            let mut received = handshake(app, &mut peer, &active, remote, &initial, deadline).expect("peer handshake");
            let handle = establish(app, &mut peer, &active, remote, deadline, &mut received).expect("established connection");
            let mut buffer = [0; 2048];
            let notice = protocol::notice(65, 0).expect("spare CID");
            udp::send(&active, remote, &peer.packet(&notice).expect("spare CID packet")).expect("send datagram");
            loop {
                if let Some(packet) = udp::recv(&active, remote, &mut buffer).expect("receive datagram")
                    && let Some(wire) = peer.receive(packet, &active, remote, None).expect("peer input")
                    && matches!(Frames::new(peer.open(wire).expect("ACK packet").into_bound().1.as_slice()).read().expect("native frame"), Some(Item::Ack { largest: 0, .. }))
                { break; }
                advance(app, deadline).expect("QUIC turn");
            }
            let mut frames = [frame::TYPE_PADDING; 1200];
            frames[0] = frame::TYPE_PING;
            udp::send(&probe, remote, &peer.packet(&frames).expect("candidate PING")).expect("send datagram");
            let token = loop {
                if let Some(wire) = udp::recv(&probe, remote, &mut buffer).expect("receive datagram") {
                    assert_eq!(&wire[1..9], &[0x59, 65, 0, 0, 0, 0, 0, 0]);
                    let (_, body) = peer.open(wire).expect("authenticated challenge").into_bound();
                    let mut frames = Frames::new(body.as_slice());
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
            Teardown::try_finish(app, stop)
        }).expect("session").expect("candidate scenario");
    })
    .expect("QUIC driver and receive retirement");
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
    let settings = Events::layout::<false>(
        32,
        Len::try_from(length).expect("receive length"),
        plan.as_ref(),
    )
    .expect("driver");
    let active = Socket::bind(BIND).expect("peer");
    active.nonblock(true);
    Teardown::new([Id::fixed::<0>()])
        .try_drive(settings, |core, stop, [d0], seeds| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(TIMEOUT)
                .expect("deadline");
            let endpoint = plan
                .bind(ReplyEvents::default(), core.driver(), seeds.0, d0)
                .expect("bind");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run(core, endpoint, TIMEOUT, |app| {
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
                    Teardown::try_finish(app, stop)
                })
                .expect("session")
                .expect("opaque CID scenario");
        })
        .expect("QUIC driver and receive retirement");
}
