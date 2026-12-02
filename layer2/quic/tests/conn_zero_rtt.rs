pub mod common;

use common::{
    recovery,
    runtime::relay,
    suite::peers::{
        self, Authority,
        packet::{self, Error as PeerError, Session, params},
    },
};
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
    conn::{
        Epoch,
        life::{accept, options::Options, tls::servers},
        stream,
    },
    errors::Code,
    proto::{early::ReplayCap, param},
    runtime::{
        endpoint::{self, owner},
        receive,
    },
    wire::{frame, packet::cid, stream::Id as StreamId, varint::VarInt},
};
use dope_test::{
    alloc::Tracker,
    harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT},
};
use o3::buffer::write::Sink as _;
use rustls::{
    client::{ClientSessionMemoryCache, ClientSessionStore as _, Resumption},
    pki_types::ServerName,
};
use std::{net::Ipv4Addr, num::NonZero, sync::Arc, time::Duration};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn early_streams_replay_and_ticket_loss() {
    let warm = Authority::params().expect("original warm client parameters");

    let ticket_cache = Arc::new(ClientSessionMemoryCache::new(16));
    for (limit, close_code, original, local, frames, expected, counts, disable, foreign, cache) in [
        (
            Some(1024),
            None,
            cid::Id::try_from(packet::CID).expect("original destination CID"),
            packet::CID,
            &[
                frame::TYPE_MAX_STREAMS_BIDI,
                2,
                frame::TYPE_MAX_STREAMS_UNI,
                2,
                0x0a,
                0,
                11,
                b'e',
                b'a',
                b'r',
                b'l',
                b'y',
                b'-',
                b'b',
                b'y',
                b't',
                b'e',
                b's',
            ][..],
            &b"early-bytes"[..],
            &[11usize][..],
            false,
            false,
            None,
        ),
        (
            Some(4),
            None,
            cid::Id::try_from([0x69; 8]).expect("original destination CID"),
            [0x6a; 8],
            &b"\x0a\x00\x04lane"[..],
            &b"lane"[..],
            &[4][..],
            false,
            false,
            None,
        ),
        (
            Some(4),
            Some(Code::ZERO),
            cid::Id::try_from([0x6b; 8]).expect("original destination CID"),
            [0x6c; 8],
            &[][..],
            &[][..],
            &[0][..],
            false,
            false,
            None,
        ),
        (
            None,
            None,
            cid::Id::try_from([0x61; 8]).expect("original destination CID"),
            [0xD2; 8],
            &b"\x0a\x00\x0enew-generation"[..],
            &b"new-generation"[..],
            &[14][..],
            false,
            false,
            None,
        ),
        (
            None,
            None,
            cid::Id::try_from([0x63; 8]).expect("original destination CID"),
            [0xA2; 8],
            &b"\x0a\x00\x09first-use"[..],
            &b"first-use"[..],
            &[9, 0][..],
            false,
            false,
            None,
        ),
        (
            None,
            None,
            cid::Id::try_from([0x64; 8]).expect("original destination CID"),
            peers::CID,
            &b"\x0a\x00\x08rejected"[..],
            &b"rejected"[..],
            &[0][..],
            true,
            false,
            None,
        ),
        (
            None,
            None,
            cid::Id::try_from([0x61; 8]).expect("original destination CID"),
            [0xB2; 8],
            &b"\x0a\x00\x11foreign-authority"[..],
            &b"foreign-authority"[..],
            &[0][..],
            false,
            true,
            None,
        ),
        (
            None,
            None,
            cid::Id::try_from([0x71; 8]).expect("original destination CID"),
            [0x71; 8],
            &[][..],
            &[][..],
            &[0][..],
            false,
            false,
            Some(&ticket_cache),
        ),
        (
            None,
            None,
            cid::Id::try_from([1, 0x62, 0x62, 0x62, 0x62, 0x62, 0x62, 0x62, 0x62])
                .expect("original lane-one Initial CID"),
            [0x42; 8],
            &b"\x0a\x00\x08lane-one"[..],
            &b"lane-one"[..],
            &[8][..],
            false,
            false,
            None,
        ),
    ] {
        let limited = limit.map(|limit| {
            let params = param::Set::builder()
                .initial_data(limit)
                .local_bidi(limit)
                .remote_bidi(limit)
                .bidi_count(1);
            let params = if limit == 4 {
                params.idle_ms(0)
            } else {
                params.stream_uni(limit).uni_count(1)
            };
            params.try_build().expect("advertised receive credit")
        });
        let defaults = Options::default();
        let (client, authority) = if let Some(cache) = cache {
            let (signing, pin) = common::peer::raw(0x39).expect("original ticket identity");
            let mut server = signing.server().expect("ticket server configuration");
            server.send_tls13_tickets = 1;
            let mut client =
                dope_tls::config::raw::Identity::client(pin).expect("ticket client configuration");
            client.resumption = Resumption::store(Arc::<ClientSessionMemoryCache>::clone(cache));
            (
                Arc::new(client),
                accept::Authority::new(server, Options::default())
                    .expect("original default ticket authority"),
            )
        } else if let Some(limited) = limited.as_ref() {
            let (client, server, _) = params::configs::<0x65, 8>().expect("TLS configuration");
            let options = Options::builder()
                .params(limited.clone())
                .local_bidi(3)
                .local_uni(3)
                .try_build()
                .expect("three local slots per direction");
            let authority = accept::Authority::with_early(
                server,
                options,
                ReplayCap::new(8).expect("session capacity"),
            )
            .expect("server authority");
            (Arc::new(client), authority)
        } else {
            let Authority { server, client } =
                Authority::try_default().expect("original identity authority");
            (client, server)
        };
        let params = if cache.is_some() {
            defaults.params()
        } else {
            limited.as_ref().unwrap_or(&warm)
        };
        let pool = servers::Pool::<0>::new(authority, NonZero::<usize>::MIN);
        let foreign = if foreign {
            Some(servers::Pool::<0>::new(
                Authority::try_default()
                    .expect("independent target authority")
                    .server,
                NonZero::<usize>::MIN,
            ))
        } else {
            None
        };
        for &resumed in if cache.is_some() || close_code.is_some() {
            &[false][..]
        } else {
            &[false, true][..]
        } {
            let (original, local) = if resumed || close_code.is_some() {
                (original, local)
            } else {
                let id = if cache.is_some() {
                    local
                } else if limit.is_some() {
                    packet::CID
                } else {
                    peers::CID
                };
                (cid::Id::try_from(id).expect("warm destination CID"), id)
            };
            let local = cid::Id::try_from(local).expect("client source CID");
            let mut encoded = Vec::new();
            (if resumed || cache.is_some() {
                params
            } else {
                &warm
            })
            .bind_client(&local)
            .encode(&mut encoded)
            .expect("same client source CID transport parameter");
            let mut peer = Session::try_parts(client.clone(), local, original, encoded)
                .expect("same cached client configuration");
            let mut initial = peer.initial().expect("client Initial");
            let early = if resumed {
                let early = peer
                    .early(frames)
                    .expect("cached zero-RTT key and application packet number");
                if counts.contains(&0) {
                    initial
                        .write_slice(&early)
                        .expect("same coalesced ciphertext");
                    None
                } else {
                    Some(early)
                }
            } else {
                None
            };
            for &early_len in if resumed { counts } else { &[0] } {
                let plan = endpoint::Plan::<0, receive::Adaptive>::new(common::retry::ENDPOINT)
                    .expect("native server plan");
                let payload = u32::try_from(initial.len()).expect("protected Initial extent");
                let settings = Needs::from_tree(plan.as_ref())
                    .expect("actual endpoint claim")
                    .apply_to(endpoint::config::Config::driver(settings::Datagram::new(
                        settings::Buffers::try_from(32u32).expect("receive entries"),
                        Len::try_from(payload).expect("actual protected receive extent"),
                    )))
                    .expect("actual native receive capacity");
                let socket = Socket::bind(common::retry::BIND).expect("client socket");
                socket.nonblock(true);
                let mut input = Vec::new();
                if !resumed || limit.is_some() || counts == &[0] {
                    let capacity = usize::try_from(common::retry::ENDPOINT.packet_buffer_bytes)
                        .expect("native output capacity");
                    input
                        .try_reserve_exact(capacity)
                        .expect("raw receive storage");
                    input.resize(capacity, 0);
                }
                let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
                let generation = recovery::executor(source, settings);
                let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
                let mut native = domain::Teardown::default();
                generation.run(
                    &mut native, (), (),
                    |(), _, core| {
                        let mut relay_events = relay::Events::default();
                        let (endpoint, bound) = {
                            let driver = core.driver();
                            let bound: Bound<Span> = Duration::from_secs(
                                if (resumed && limit == Some(4)) || close_code.is_some() { 30 } else { 2 },
                            ).into();
                            let target = if resumed { foreign.as_ref().unwrap_or(&pool) } else { &pool };
                            let endpoint = owner::pool::Binding::<0>::new(target).bind(
                                common::retry::BIND, &mut relay_events, plan, driver,
                            ).expect("same native server authority");
                            (endpoint, bound)
                        };
                        let remote = endpoint.local_addr();
                        let mut completion = session::Completion::new();
                        core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                            relay::send(&socket, remote, None, &initial).expect("Initial send");
                            if let Some(early) = early.as_ref() {
                                relay::send(&socket, remote, None, early).expect("zero-RTT send");
                            }
                            if (resumed && limit == Some(4)) || close_code.is_some() {
                                let mut wire_bytes = 0u64;
                                let mut received_bytes = (initial.len()
                                    + early.as_ref().map_or(0, Vec::len)) as u64;
                                let mut raw = [0u8; 1200];
                                let (handle, mut long) = loop {
                                    match socket.recv_from(&mut input) {
                                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                                        result => {
                                            let (len, from) = result.expect("unacknowledged server flight");
                                            assert_eq!(from, remote);
                                            wire_bytes += len as u64;
                                        }
                                    }
                                    let mut turn = app.turn(bound).expect("amplification turn");
                                    if let Some((endpoint, step)) = turn.step() {
                                        let now = step.now();
                                        assert!(endpoint.handler().received.is_empty());
                                        assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                        if let Some(handle) = endpoint.handler().created.first().copied() {
                                            assert_eq!(endpoint.len(), 1);
                                            let (_, _, view) = endpoint.inspect(handle)
                                                .expect("same unvalidated connection");
                                            assert!(!view.is_ready());
                                            assert!(!view.is_valid());
                                            let received = view.received();
                                            assert!(received <= received_bytes);
                                            let left = (3 * received).checked_sub(wire_bytes)
                                                .expect("native amplification bound");
                                            if received == received_bytes
                                                && left < raw.len() as u64
                                                && view.next_timer().is_none()
                                                && endpoint.deadline(now)
                                                    .is_none_or(|due| due > now.into_raw())
                                            {
                                                let cid = view.local_cids().next()
                                                    .expect("routable server CID");
                                                assert_eq!(cid.len(), 8);
                                                raw[1..9].copy_from_slice(cid);
                                                let long = view.unacked(Epoch::Initial)
                                                    + view.unacked(Epoch::Handshake);
                                                let _ = turn.finish().expect("finish blocked amplification turn");
                                                break (handle, long);
                                            }
                                        }
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("amplification wait");
                                };
                                for _ in 0..2 {
                                    let left = (3 * received_bytes).checked_sub(wire_bytes)
                                        .expect("observed amplification credit");
                                    let added = (raw.len() - usize::try_from(left)
                                        .expect("remaining wire credit")).div_ceil(3).max(9);
                                    let before = wire_bytes;
                                    relay::send(&socket, remote, None, &raw[..added])
                                        .expect("known-connection raw credit");
                                    received_bytes += added as u64;
                                    loop {
                                        match socket.recv_from(&mut input) {
                                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                                            result => {
                                                let (len, from) = result.expect("native PTO flight");
                                                assert_eq!(from, remote);
                                                wire_bytes += len as u64;
                                            }
                                        }
                                        let mut turn = app.turn(bound).expect("native PTO turn");
                                        if let Some((endpoint, step)) = turn.step() {
                                            let now = step.now();
                                            assert!(endpoint.handler().received.is_empty());
                                            assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                            let (_, _, view) = endpoint.inspect(handle)
                                                .expect("same early owner");
                                            assert!(!view.is_ready());
                                            assert!(!view.is_valid());
                                            let received = view.received();
                                            assert!(received <= received_bytes);
                                            let left = (3 * received).checked_sub(wire_bytes)
                                                .expect("native amplification bound");
                                            let next = view.unacked(Epoch::Initial)
                                                + view.unacked(Epoch::Handshake);
                                            if received == received_bytes
                                                && wire_bytes > before && next > long
                                                && left < raw.len() as u64
                                                && view.next_timer().is_none()
                                                && endpoint.deadline(now)
                                                    .is_none_or(|due| due > now.into_raw())
                                            {
                                                long = next;
                                                let _ = turn.finish().expect("finish native PTO turn");
                                                break;
                                            }
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("native PTO wait");
                                    }
                                }
                                let left = (3 * received_bytes).checked_sub(wire_bytes)
                                    .expect("remaining native credit");
                                assert!(left < 29);
                                if left == 0 {
                                    relay::send(&socket, remote, None, &raw[..9])
                                        .expect("positive sub-packet credit");
                                    received_bytes += 9;
                                }
                                let application = loop {
                                    let mut turn = app.turn(bound).expect("early credit turn");
                                    if let Some((mut endpoint, step)) = turn.step() {
                                        let now = step.now();
                                        assert!(endpoint.handler().received.is_empty());
                                        assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                        let (_, _, view) = endpoint.inspect(handle)
                                            .expect("same blocked owner");
                                        assert!(!view.is_ready());
                                        assert!(!view.is_valid());
                                        let received = view.received();
                                        assert!(received <= received_bytes);
                                        if received == received_bytes {
                                            assert!((1..29).contains(&(3 * received - wire_bytes)));
                                            assert_eq!(view.next_timer(), None);
                                            let application = view.unacked(Epoch::Application);
                                            endpoint.with_conn(now, handle, |connection| {
                                                let mut conn = connection.expect("early receive owner");
                                                if let Some(code) = close_code {
                                                    conn.close(code, Vec::new());
                                                } else {
                                                    let id = conn.resolve_recv(
                                                        StreamId::new(0).expect("early bidirectional stream"),
                                                    ).expect("incoming stream direction");
                                                    let mut bytes = Vec::new();
                                                    assert_eq!(conn.recv(id, &mut bytes), Ok(4));
                                                    assert_eq!(bytes, b"lane");
                                                }
                                            });
                                            let _ = turn.finish().expect("finish early credit return");
                                            break application;
                                        }
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("positive credit wait");
                                };
                                if close_code.is_some() {
                                    let (deadline, bound) = loop {
                                        let mut turn = app.turn(bound).expect("blocked close turn");
                                        if let Some((endpoint, step)) = turn.step() {
                                            let now = step.now();
                                            assert!(endpoint.handler().received.is_empty());
                                            assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                            let (_, _, view) = endpoint.inspect(handle)
                                                .expect("pending close owner");
                                            assert!(view.is_closing());
                                            assert!(!view.is_valid());
                                            assert_eq!(view.received(), received_bytes);
                                            if let Some(deadline) = view.next_timer()
                                                && deadline > now.into_raw()
                                                && endpoint.deadline(now) == Some(deadline)
                                            {
                                                let bound: Bound<Span> = deadline
                                                    .duration_since(now.into_raw()).checked_add(TIMEOUT)
                                                    .expect("terminal wait budget").into();
                                                let _ = turn.finish().expect("finish blocked close turn");
                                                break (deadline, bound);
                                            }
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("blocked close wait");
                                    };
                                    relay::send(&socket, remote, None, &raw)
                                        .expect("raw terminal credit");
                                    received_bytes += raw.len() as u64;
                                    let mut close_bytes = 0u64;
                                    loop {
                                        match socket.recv_from(&mut input) {
                                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                                            result => {
                                                let (len, from) = result.expect("protected close");
                                                assert_eq!(from, remote);
                                                assert_eq!(close_bytes, 0);
                                                assert!(len >= 29);
                                                close_bytes = len as u64;
                                                wire_bytes += close_bytes;
                                            }
                                        }
                                        let mut turn = app.turn(bound).expect("close publication turn");
                                        if let Some((endpoint, _)) = turn.step() {
                                            assert!(endpoint.handler().received.is_empty());
                                            assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                            let (_, _, view) = endpoint.inspect(handle)
                                                .expect("emitted close owner");
                                            assert!(view.is_closing());
                                            assert!(!view.is_valid());
                                            assert_eq!(view.next_timer(), Some(deadline));
                                            assert!(view.received() <= received_bytes);
                                            if view.received() == received_bytes && close_bytes != 0 {
                                                assert!(wire_bytes <= 3 * received_bytes);
                                                let _ = turn.finish().expect("finish protected close");
                                                break;
                                            }
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("close publication wait");
                                    }
                                    loop {
                                        match socket.recv_from(&mut input) {
                                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                                            result => {
                                                let (len, _) = result.expect("post-close socket");
                                                panic!("unexpected repeated close: {len}");
                                            }
                                        }
                                        let mut turn = app.turn(bound).expect("closing expiry turn");
                                        if let Some((endpoint, _)) = turn.step() {
                                            assert!(endpoint.handler().received.is_empty());
                                            assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                            if let Some((_, _, view)) = endpoint.inspect(handle) {
                                                assert!(view.is_closing());
                                                assert_eq!(view.next_timer(), Some(deadline));
                                            } else {
                                                let _ = turn.finish().expect("finish native close expiry");
                                                break;
                                            }
                                        }
                                        turn.wait(bound, Duration::from_millis(10))
                                            .expect("closing expiry wait");
                                    }
                                    stop.fire().expect("terminal amplification shutdown");
                                    return app.run_for(TIMEOUT).map(|_| ());
                                }
                                loop {
                                    let mut turn = app.turn(bound).expect("blocked control turn");
                                    if let Some((endpoint, step)) = turn.step() {
                                        let now = step.now();
                                        assert!(endpoint.handler().received.is_empty());
                                        assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                        let (_, _, view) = endpoint.inspect(handle)
                                            .expect("same pending flow-control owner");
                                        assert_eq!(view.received(), received_bytes);
                                        assert!(!view.is_ready());
                                        assert!(!view.is_valid());
                                        assert_eq!(view.next_timer(), None);
                                        assert_eq!(view.unacked(Epoch::Application), application);
                                        if endpoint.deadline(now)
                                            .is_none_or(|due| due > now.into_raw())
                                        {
                                            let _ = turn.finish().expect("finish idle native control turn");
                                            break;
                                        }
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("blocked control wait");
                                }
                                relay::send(&socket, remote, None, &raw)
                                    .expect("raw ingress credit");
                                received_bytes += raw.len() as u64;
                                let mut control_bytes = 0u64;
                                loop {
                                    match socket.recv_from(&mut input) {
                                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                                        result => {
                                            let (len, from) = result.expect("protected flow-control output");
                                            assert_eq!(from, remote);
                                            assert!(len >= 29);
                                            wire_bytes += len as u64;
                                            if input[0] & 0xc0 == 0x40 {
                                                control_bytes += len as u64;
                                                assert!(control_bytes < raw.len() as u64);
                                            }
                                        }
                                    }
                                    let mut turn = app.turn(bound).expect("flow-control publication turn");
                                    if let Some((endpoint, _)) = turn.step() {
                                        assert!(endpoint.handler().received.is_empty());
                                        assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                        let (_, _, view) = endpoint.inspect(handle)
                                            .expect("same protected credit owner");
                                        assert!(!view.is_ready());
                                        assert!(!view.is_valid());
                                        assert!(view.received() <= received_bytes);
                                        if view.received() == received_bytes && control_bytes != 0
                                            && view.unacked(Epoch::Application) > application
                                        {
                                            assert!(wire_bytes <= 3 * received_bytes);
                                            let _ = turn.finish().expect("finish protected credit publication");
                                            break;
                                        }
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("flow-control publication wait");
                                }
                                relay::send(&socket, remote, None, &initial)
                                    .expect("repeated authenticated Initial");
                                received_bytes += initial.len() as u64;
                                loop {
                                    let mut turn = app.turn(bound).expect("Initial replay accounting turn");
                                    if let Some((endpoint, _)) = turn.step() {
                                        assert!(endpoint.handler().received.is_empty());
                                        assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                        let (_, _, view) = endpoint.inspect(handle)
                                            .expect("same replayed Initial owner");
                                        assert!(!view.is_valid());
                                        assert!(view.received() <= received_bytes);
                                        if view.received() == received_bytes {
                                            let _ = turn.finish().expect("finish Initial replay accounting");
                                            break;
                                        }
                                    }
                                    turn.wait(bound, Duration::from_millis(10))
                                        .expect("Initial replay accounting wait");
                                }
                                stop.fire().expect("early control shutdown");
                                return app.run_for(TIMEOUT).map(|_| ());
                            }
                            let mut pending_finish = None;
                            let mut received = Vec::new();
                            let (finish, handle) = loop {
                                if !resumed || limit.is_some() || counts == &[0] {
                                    match socket.recv_from(&mut input) {
                                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                                        result => {
                                            let (len, from) = result.expect("server handshake flight");
                                            assert_eq!(from, remote);
                                            let _ = peer.receive(&mut input[..len], &socket, remote, None)
                                                .expect("original handshake epochs");
                                            if pending_finish.is_none() {
                                                match peer.finish(None) {
                                                    Err(PeerError::NotDone) => {}
                                                    result => {
                                                        pending_finish = Some(result.expect("client Finished"));
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                let mut turn = app.turn(bound).expect("early turn");
                                if let Some((mut endpoint, step)) = turn.step() {
                                    let now = step.now();
                                    assert!(endpoint.handler().received.is_empty());
                                    assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                    if let Some(handle) = endpoint.handler().created.first().copied() {
                                        endpoint.with_conn(now, handle, |connection| {
                                            let mut conn = connection.expect("same opening connection");
                                            assert!(!conn.view().is_ready());
                                            if resumed {
                                                let stream = conn.resolve_recv(
                                                    StreamId::new(0).expect("peer bidirectional stream"),
                                                ).expect("incoming stream direction");
                                                conn.recv(stream, &mut received)
                                                    .expect("early receive capacity");
                                                assert!(received.len() <= early_len);
                                            }
                                        });
                                        if resumed && !limit.is_some() && counts != &[0]
                                            && received.len() == early_len
                                        {
                                            assert_eq!(received, &expected[..early_len]);
                                            let _ = turn.finish().expect("finish early identity turn");
                                            stop.fire().expect("early identity shutdown");
                                            return app.run_for(TIMEOUT).map(|_| ());
                                        }
                                        if !resumed || received.len() == early_len {
                                            if let Some(finish) = pending_finish.take() {
                                                if resumed && disable {
                                                    let (result, count) = Tracker::count(|| endpoint.reject_early());
                                                    result.expect("same live authority");
                                                    assert_eq!(count, 0);
                                                }
                                                let _ = turn.finish().expect("finish early turn");
                                                break (finish, handle);
                                            }
                                        }
                                    }
                                }
                                turn.wait(bound, Duration::from_millis(10)).expect("early wait");
                            };
                            if resumed {
                                assert_eq!(received, &expected[..early_len]);
                            }
                            relay::send(&socket, remote, None, &finish).expect("Finished send");
                            loop {
                                let mut turn = app.turn(bound).expect("establishment turn");
                                let ready = if let Some((mut endpoint, step)) = turn.step() {
                                    let now = step.now();
                                    assert!(endpoint.handler().received.is_empty());
                                    assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                    let (_, _, view) = endpoint.inspect(handle).expect("same live connection");
                                    if view.is_ready() {
                                        if resumed {
                                            assert_eq!(view.is_early(), early_len != 0);
                                        }
                                        if resumed && limit.is_some() {
                                            endpoint.with_conn(now, handle, |connection| {
                                                let mut conn = connection.expect("same established connection");
                                                for expected in [1, 5] {
                                                    assert_eq!(
                                                        conn.open_bidi().map(|stream| stream.id().get()),
                                                        Ok(expected),
                                                    );
                                                }
                                                assert_eq!(
                                                    conn.open_bidi().map(|stream| stream.id().get()),
                                                    Err(stream::Error::PeerLimit),
                                                );
                                                for expected in [3, 7] {
                                                    assert_eq!(
                                                        conn.open_uni().map(|stream| stream.id().get()),
                                                        Ok(expected),
                                                    );
                                                }
                                                assert_eq!(
                                                    conn.open_uni().map(|stream| stream.id().get()),
                                                    Err(stream::Error::PeerLimit),
                                                );
                                                let stream = conn.resolve_bidi(
                                                    StreamId::new(0).expect("original peer stream"),
                                                ).expect("original response stream");
                                                conn.send(stream.send(), b"late-1rtt")
                                                    .expect("established response credit");
                                            });
                                        }
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                };
                                if ready {
                                    let _ = turn.finish().expect("finish establishment turn");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10)).expect("establishment wait");
                            }
                            if resumed {
                                let data = if limit.is_some() { &[frame::TYPE_MAX_STREAMS_BIDI, 3][..] } else { frames };
                                let next = peer.packet(data)
                                    .expect("one-RTT continues application packet numbers");
                                relay::send(&socket, remote, None, &next).expect("one-RTT input send");
                            }
                            let mut late = Vec::new();
                            let mut dropped = None;
                            let mut acknowledgment = None;
                            'application: loop {
                                if (!resumed || limit.is_some()) && acknowledgment.is_none() {
                                    match socket.recv_from(&mut input) {
                                        Err(native::Error::Syscall(error)) if error.is_block() => {}
                                        result => {
                                            let (len, from) = result.expect("server application flight");
                                            assert_eq!(from, remote);
                                            if let Some(wire) = peer.receive(
                                                &mut input[..len], &socket, remote, None,
                                            ).expect("original packet epochs") {
                                                let opened = peer.open(wire).expect("native application key");
                                                let number = opened.number().get();
                                                let mut rest = opened.body();
                                                let mut elicits = false;
                                                while let Some((&tag, tail)) = rest.split_first() {
                                                    let mut cursor = frame::decode::Cursor::new(tail);
                                                    elicits |= !matches!(
                                                        tag, frame::TYPE_PADDING | frame::TYPE_ACK
                                                            | frame::TYPE_ACK_ECN | 0x1c | 0x1d,
                                                    );
                                                    match tag {
                                                        frame::TYPE_PADDING | frame::TYPE_PING
                                                            | frame::TYPE_HANDSHAKE_DONE => {}
                                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                            let largest = cursor.varint().expect("ACK largest");
                                                            cursor.skip().expect("ACK delay");
                                                            let count = cursor.varint().expect("ACK range count");
                                                            let first = cursor.varint().expect("ACK first range");
                                                            cursor.ranges(count, largest, first).expect("ACK ranges");
                                                            if tag == frame::TYPE_ACK_ECN {
                                                                for _ in 0..3 {
                                                                    cursor.skip().expect("ECN counter");
                                                                }
                                                            }
                                                        }
                                                        frame::TYPE_CRYPTO => {
                                                            if let Some(cache) = cache {
                                                                if let Some((first, offset, len)) = dropped {
                                                                    assert!(number > first, "new packet number for retained CRYPTO");
                                                                    let offset = offset.pack();
                                                                    let len = len.pack();
                                                                    assert!(tail.starts_with(offset.as_ref()));
                                                                    assert!(tail.get(offset.as_ref().len()..)
                                                                        .expect("retained CRYPTO length").starts_with(len.as_ref()));
                                                                    peer.read_crypto(Epoch::Application, &mut cursor)
                                                                        .expect("retained native session ticket");
                                                                } else {
                                                                    let offset = cursor.varint().expect("lost CRYPTO offset");
                                                                    let len = cursor.varint().expect("lost CRYPTO length");
                                                                    assert_eq!(offset, VarInt::ZERO);
                                                                    assert_ne!(len, VarInt::ZERO);
                                                                    cursor.data(len).expect("lost CRYPTO data");
                                                                    dropped = Some((number, offset, len));
                                                                    assert!(cache.take_tls13_ticket(
                                                                        &ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
                                                                    ).is_none());
                                                                }
                                                            } else {
                                                                peer.read_crypto(Epoch::Application, &mut cursor)
                                                                    .expect("native session ticket");
                                                            }
                                                        }
                                                        frame::TYPE_MAX_STREAM_DATA => {
                                                            cursor.varint().expect("credit stream");
                                                            cursor.varint().expect("stream credit");
                                                        }
                                                        frame::TYPE_NEW_TOKEN => {
                                                            let len = cursor.varint().expect("token length");
                                                            cursor.data(len).expect("token");
                                                        }
                                                        frame::TYPE_NEW_CONNECTION_ID => {
                                                            cursor.skip().expect("CID sequence");
                                                            cursor.skip().expect("CID retire prior to");
                                                            let len = usize::from(cursor.array::<1>()
                                                                .expect("CID length")[0]);
                                                            cursor.bytes(len, len).expect("CID");
                                                            cursor.array::<16>().expect("reset token");
                                                        }
                                                        frame::TYPE_RETIRE_CONNECTION_ID => {
                                                            cursor.varint().expect("retired CID sequence");
                                                        }
                                                        0x08..=0x0f => {
                                                            assert!(resumed);
                                                            assert_eq!(cursor.varint().expect("stream ID").get(), 0);
                                                            assert_eq!(tag & 1, 0);
                                                            let offset = if tag & 4 != 0 {
                                                                cursor.varint().expect("stream offset").get()
                                                            } else {
                                                                0
                                                            };
                                                            let data = if tag & 2 != 0 {
                                                                let len = cursor.varint().expect("stream length");
                                                                cursor.data(len).expect("stream payload")
                                                            } else {
                                                                cursor.rest()
                                                            };
                                                            let start = usize::try_from(offset)
                                                                .expect("response offset");
                                                            let end = start.checked_add(data.len())
                                                                .expect("response extent");
                                                            assert_eq!(b"late-1rtt".get(start..end), Some(data));
                                                            assert!(start <= late.len(), "contiguous response");
                                                            let skipped = late.len() - start;
                                                            if skipped < data.len() {
                                                                late.write_slice(&data[skipped..])
                                                                    .expect("response storage");
                                                            }
                                                            if tag & 2 == 0 {
                                                                break;
                                                            }
                                                        }
                                                        0x1c | 0x1d => {
                                                            cursor.skip().expect("close code");
                                                            if tag == 0x1c {
                                                                cursor.skip().expect("close frame type");
                                                            }
                                                            let len = cursor.varint().expect("close reason length");
                                                            cursor.data(len).expect("close reason");
                                                        }
                                                        value => Err::<(), _>(
                                                            frame::decode::error::Fault::BadType { value },
                                                        ).expect("native application frame"),
                                                    }
                                                    rest = cursor.rest();
                                                }
                                                if elicits && (cache.is_none()
                                                    || matches!(&peer.tls, rustls::quic::Connection::Client(tls)
                                                        if tls.tls13_tickets_received() > 0))
                                                {
                                                    let number = VarInt::try_from(number).expect("ACK number");
                                                    let mut ack = Vec::new();
                                                    ack.write_slices([
                                                        &[frame::TYPE_ACK], number.pack().as_ref(), &[0, 0, 0],
                                                    ]).expect("ACK frame");
                                                    let ack = peer.packet(&ack).expect("same application number owner");
                                                    if cache.is_some() {
                                                        acknowledgment = Some(ack);
                                                    } else {
                                                        relay::send(&socket, remote, None, &ack).expect("ACK send");
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                let mut turn = app.turn(bound).expect("application turn");
                                let complete = if let Some((mut endpoint, step)) = turn.step() {
                                    let now = step.now();
                                    assert!(endpoint.handler().received.is_empty());
                                    assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                    if let Some(cache) = cache {
                                        let (_, _, view) = endpoint.inspect(handle).expect("same ticket server");
                                        assert!(view.is_ready());
                                        if dropped.is_some() {
                                            assert_ne!(view.unacked(Epoch::Application), 0);
                                            assert!(view.next_timer().is_some(), "retained packet timer");
                                        }
                                        if let Some(ack) = acknowledgment.take() {
                                            let pending = view.unacked(Epoch::Application);
                                            let _ = turn.finish().expect("finish ticket retransmission turn");
                                            relay::send(&socket, remote, None, &ack).expect("ticket ACK send");
                                            loop {
                                                let mut turn = app.turn(bound).expect("ticket ACK turn");
                                                if let Some((endpoint, step)) = turn.step() {
                                                    assert!(endpoint.handler().received.is_empty());
                                                    assert!(endpoint.handler().socket_failures.is_none(), "{:?}", endpoint.handler().socket_failures);
                                                    let (_, _, view) = endpoint.inspect(handle)
                                                        .expect("same retained ticket connection");
                                                    assert!(view.is_ready());
                                                    if view.unacked(Epoch::Application) < pending {
                                                        assert!(cache.take_tls13_ticket(
                                                            &ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
                                                        ).is_some());
                                                        let _ = turn.finish().expect("finish ticket ACK turn");
                                                        break 'application;
                                                    }
                                                }
                                                turn.wait(bound, Duration::from_millis(10)).expect("ticket ACK wait");
                                            }
                                        }
                                        false
                                    } else if resumed && !limit.is_some() {
                                        endpoint.with_conn(now, handle, |connection| {
                                            let mut conn = connection.expect("same rejected-early connection");
                                            let stream = conn.resolve_recv(
                                                StreamId::new(0).expect("original peer stream"),
                                            ).expect("incoming stream direction");
                                            conn.recv(stream, &mut late).expect("one-RTT receive capacity");
                                            assert!(late.len() <= expected.len());
                                            late.len() == expected.len()
                                        })
                                    } else if resumed {
                                        if late.len() == 9 {
                                            endpoint.with_conn(now, handle, |connection| {
                                                let mut conn = connection.expect("same application connection");
                                                match conn.open_bidi().map(|stream| stream.id().get()) {
                                                    Ok(id) => {
                                                        assert_eq!(id, 9);
                                                        true
                                                    }
                                                    Err(stream::Error::PeerLimit) => false,
                                                    result => {
                                                        result.expect("one-RTT stream admission");
                                                        false
                                                    }
                                                }
                                            })
                                        } else {
                                            false
                                        }
                                    } else if let rustls::quic::Connection::Client(client) = &peer.tls {
                                        if client.tls13_tickets_received() > 0 {
                                            if disable {
                                                endpoint.reject_early().expect("disable before resumed accept");
                                            }
                                            true
                                        } else {
                                            false
                                        }
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                };
                                if complete {
                                    let _ = turn.finish().expect("finish application turn");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10)).expect("application wait");
                            }
                            if resumed {
                                assert_eq!(late, if limit.is_some() { &b"late-1rtt"[..] } else { expected });
                            }
                            stop.fire().expect("shutdown");
                            app.run_for(TIMEOUT).map(|_| ())
                        }).expect("native retirement").expect("application");
                        assert!(relay_events.socket_failures.is_none(), "{:?}", relay_events.socket_failures);
                        assert!(relay_events.received.is_empty(), "{:?}", relay_events.received);
                    },
                    &mut teardown,
                ).as_ref().map_err(|error| error.cause()).expect("driver retirement");
                teardown.verify().expect("endpoint retirement");
            }
        }
    }
}
