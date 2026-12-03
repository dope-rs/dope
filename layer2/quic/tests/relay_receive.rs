pub mod common;

use common::{
    peer::Initial,
    retry::{ENDPOINT, Events},
};
use dope_quic::{
    runtime::endpoint::config::Config,
    wire::frame::decode::{Cursor, error::Fault},
};
use dope_tls::config;

use common::{
    recovery,
    runtime::relay,
    suite::peers::packet::{self, bytes},
};
use dope::{
    core::{
        driver::route::Id,
        executor::{
            Build as _,
            drive::clock::{Bound, Span},
            session::Session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::{accept, options::Options, tls::servers},
    proto::{param, path::Peer},
    runtime::{
        endpoint::{self, owner::pool},
        receive, routing,
    },
    security::relay::{Key, Ticket},
    wire::{
        frame,
        packet::{cid, long::retry, version},
    },
};
use dope_test::harness::peer::{self, udp::Socket};
use dope_test::harness::scenario::TIMEOUT;
use std::{num::NonZero, time::Duration};

#[test]
fn retry_binds_full_route() {
    let (identity, _) = common::peer::raw(0x39).expect("server identity");
    let options = Options::builder()
        .retry([0x9a; 32])
        .try_build()
        .expect("Retry policy");
    let auth = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = servers::Pool::new(auth, NonZero::new(4).expect("handshake capacity"));
    let bind = routing::Single::new("127.0.0.1:0".parse().expect("native bind"));
    let plan = endpoint::Plan::<0, receive::Adaptive>::single(
        Config {
            max_conns: 4,
            outgoing_capacity: 8,
            outgoing_bytes_capacity: 1200 * 8,
            packet_buffer_slots: 8,
            packet_buffer_bytes: 1200,
            ..ENDPOINT
        },
        &bind,
    )
    .expect("inner 1200 plus outer ticket");
    let settings = Events::settings(32, &plan).expect("native resources");
    let first = Socket::bind(([127, 0, 0, 1], 0).into()).expect("first relay socket");
    let second = Socket::bind(([127, 0, 0, 1], 0).into()).expect("second relay socket");
    first.nonblock(true);
    second.nonblock(true);
    let physical = first.local_addr().expect("relay address");
    let key = Key::try_new().expect("ticket key");
    let ticket = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    let dcid = [0x51; 8];
    let scid = [0x71; 8];
    let initial = Initial::new(&dcid, &scid, 0)
        .seal(&[0x01])
        .expect("Initial");
    assert_eq!(initial.len(), 1200);
    let initial = relay::frame(Some(ticket), &initial).expect("request framing");
    assert_eq!(initial.len(), 1231);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();

    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |_, _, core| {
            let mut events = relay::Events::default();
            let (server, timeout) = {
                let timeout = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("deadline");
                let driver = core.driver();
                let server = pool::Binding::new(&pool)
                    .bind_single(bind, &mut events, plan, driver)
                    .expect("single relay endpoint");
                (server, timeout)
            };
            let address = server.local_addr();
            assert_eq!(
                first.send_to(&initial, address).expect("initial send"),
                initial.len()
            );
            let bound: Bound<Span> = TIMEOUT.into();
            Session::run_for(core, server, TIMEOUT, |app| {
                let mut phase = 0;
                let mut accepted = Vec::new();
                let mut buffer = [0; 2048];
                loop {
                    let mut turn = app.turn(bound)?;
                    if let Some((server, step)) = turn.step() {
                        assert!(
                            !timeout.is_due(step.now()),
                            "relay test timed out in phase {}",
                            phase
                        );
                        loop {
                            let len = match first.recv_from(&mut buffer) {
                                Ok((len, from)) => {
                                    assert_eq!(from, address);
                                    len
                                }
                                Err(peer::Error::Syscall(error)) if error.is_block() => {
                                    break;
                                }
                                Err(error) => panic!("relay receive: {error:?}"),
                            };
                            assert_eq!(&buffer[..Ticket::LEN], ticket.as_bytes());
                            let wire = &buffer[Ticket::LEN..len];
                            match phase {
                                0 => {
                                    let retry = retry::Ref::decode(wire).expect("framed Retry");
                                    let mut storage = Vec::new();
                                    let verified = retry
                                        .verify_into(
                                            cid::Ref::new(&dcid).expect("original CID"),
                                            cid::Ref::new(&scid).expect("client CID"),
                                            &mut storage,
                                        )
                                        .expect("Retry verification")
                                        .expect("Retry integrity excludes ticket");
                                    accepted = Initial::new(verified.scid().into_slice(), &scid, 0)
                                        .token(verified.token())
                                        .seal(&[0x01])
                                        .expect("retried Initial");
                                    let reticket = relay::frame(Some(changed), &accepted)
                                        .expect("changed ticket framing");
                                    first
                                        .send_to(&reticket, address)
                                        .expect("changed ticket send");
                                    let replayed = relay::frame(Some(ticket), &accepted)
                                        .expect("changed physical framing");
                                    second
                                        .send_to(&replayed, address)
                                        .expect("changed physical send");
                                    first
                                        .send_to(&accepted, address)
                                        .expect("direct replay of relay token");
                                    let barrier = relay::frame(Some(ticket), &relay::NEGOTIATION)
                                        .expect("barrier framing");
                                    first.send_to(&barrier, address).expect("barrier send");
                                    phase = 1;
                                }
                                1 => {
                                    version::Negotiation::decode(wire).expect("processing barrier");
                                    assert!(
                                        server.handler().created.is_empty(),
                                        "changed routes must not consume Retry proof"
                                    );
                                    let accepted = relay::frame(Some(ticket), &accepted)
                                        .expect("same-route framing");
                                    first
                                        .send_to(&accepted, address)
                                        .expect("same-route Retry proof");
                                    phase = 2;
                                }
                                _ => {}
                            }
                        }
                        if phase == 2 && server.handler().created.len() == 1 {
                            let handle = server.handler().created[0];
                            let route = server
                                .inspect(handle)
                                .expect("accepted connection")
                                .2
                                .peer_route();
                            assert_eq!(route, Some(Peer::relayed(physical, ticket)));
                            assert!(
                                server.handler().received.is_empty(),
                                "{:?}",
                                server.handler().received
                            );
                            assert_eq!(server.handler().certificates, 0);
                            stop.fire().expect("shutdown");
                            let _ = turn.finish()?;
                            break;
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
        },
        |result| result.expect("driver retirement"),
    );
    teardown.verify().expect("native retirement");
}

#[test]
fn validates_ticket_change() {
    let params = param::Set::builder()
        .udp_max(1200)
        .datagram(Some(1200))
        .try_build()
        .expect("transport parameters");
    let options = Options::builder()
        .params(params.clone())
        .try_build()
        .expect("connection options");
    let (identity, public) = common::peer::raw(0x5a).expect("server identity");
    let mut client = packet::Session::try_new(
        config::raw::Identity::client(public).expect("client TLS"),
        &params,
    )
    .expect("wire peer");
    let auth = accept::Authority::<0>::new(identity.server().expect("server TLS"), options)
        .expect("server authority");
    let pool = servers::Pool::new(auth, NonZero::<usize>::MIN);
    let bind = routing::Single::new("127.0.0.1:0".parse().expect("native bind"));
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
    let socket = Socket::bind(([127, 0, 0, 1], 0).into()).expect("relay socket");
    socket.nonblock(true);
    let physical = socket.local_addr().expect("relay address");
    let key = Key::try_new().expect("ticket key");
    let original = key.issue(0, "10.0.0.1:5000".parse().expect("original peer"));
    let changed = key.issue(0, "10.0.0.1:5001".parse().expect("changed peer"));
    let spare = [0x65; 8];
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();

    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |_, _, core| {
            let mut events = relay::Events::default();
            let (server, timeout) = {
                let timeout = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("deadline");
                let driver = core.driver();
                let server = pool::Binding::new(&pool)
                    .bind_single(bind, &mut events, plan, driver)
                    .expect("native relay endpoint");
                (server, timeout)
            };
            let remote = server.local_addr();
            relay::send(
                &socket,
                remote,
                Some(original),
                &client.initial().expect("Initial"),
            )
            .expect("initial relay input");
            let bound: Bound<Span> = TIMEOUT.into();
            Session::run_for(core, server, TIMEOUT, |app| {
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
                        loop {
                            let len = match socket.recv(&mut buffer) {
                                Ok(len) => len,
                                Err(peer::Error::Syscall(error)) if error.is_block() => break,
                                Err(error) => panic!("native framed output: {error:?}"),
                            };
                            assert!(len > Ticket::LEN && len <= 1200 + Ticket::LEN);
                            let (prefix, inner) = buffer[..len].split_at_mut(Ticket::LEN);
                            assert!(prefix == original.as_bytes() || prefix == changed.as_bytes());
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
                            let mut rest = packet.body();
                            while let Some((&tag, tail)) = rest.split_first() {
                                let mut cursor = Cursor::new(tail);
                                match tag {
                                    frame::TYPE_PADDING
                                    | frame::TYPE_PING
                                    | frame::TYPE_HANDSHAKE_DONE => {}
                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                        let largest = cursor
                                            .varint()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        cursor
                                            .skip()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        let count = cursor
                                            .varint()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        let first = cursor
                                            .varint()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        cursor
                                            .ranges(count, largest, first)
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 {
                                                cursor
                                                    .skip()
                                                    .map_err(packet::Error::Frame)
                                                    .expect("native framed output");
                                            }
                                        }
                                    }
                                    frame::TYPE_CRYPTO => {
                                        cursor
                                            .skip()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        let len = cursor
                                            .varint()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        cursor
                                            .data(len)
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                    }
                                    frame::TYPE_NEW_TOKEN => {
                                        let len = cursor
                                            .varint()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        cursor
                                            .data(len)
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                    }
                                    frame::TYPE_NEW_CONNECTION_ID => {
                                        cursor
                                            .skip()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        cursor
                                            .skip()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        let len = usize::from(
                                            cursor
                                                .array::<1>()
                                                .map_err(packet::Error::Frame)
                                                .expect("native framed output")[0],
                                        );
                                        cursor
                                            .bytes(len, len)
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        cursor
                                            .array::<16>()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                    }
                                    frame::TYPE_RETIRE_CONNECTION_ID => cursor
                                        .skip()
                                        .map_err(packet::Error::Frame)
                                        .expect("native framed output"),
                                    frame::TYPE_PATH_RESPONSE | frame::TYPE_PATH_CHALLENGE => {
                                        let data = cursor
                                            .array::<8>()
                                            .map_err(packet::Error::Frame)
                                            .expect("native framed output");
                                        if tag == frame::TYPE_PATH_CHALLENGE {
                                            assert!(phase >= 2);
                                            nonces[usize::from(!previous)] = Some(*data);
                                        }
                                    }
                                    0x30 | 0x31 => {
                                        let data = if tag == 0x31 {
                                            let len = cursor
                                                .varint()
                                                .map_err(packet::Error::Frame)
                                                .expect("native framed output");
                                            cursor
                                                .data(len)
                                                .map_err(packet::Error::Frame)
                                                .expect("native framed output")
                                        } else {
                                            cursor.rest()
                                        };
                                        assert_eq!(phase, 4);
                                        assert_eq!(prefix, changed.as_bytes());
                                        assert_eq!(data, b"migrated");
                                        seen = true;
                                        if tag == 0x30 {
                                            break;
                                        }
                                    }
                                    value => {
                                        panic!(
                                            "native framed output: {:?}",
                                            packet::Error::Frame(Fault::BadType { value })
                                        );
                                    }
                                }
                                rest = cursor.rest();
                            }
                        }
                        if phase == 0 {
                            match client.finish(None) {
                                Ok(packet) => {
                                    relay::send(&socket, remote, Some(original), &packet)
                                        .expect("handshake finish");
                                    phase = 1;
                                }
                                Err(packet::Error::NotDone) => break 'pending,
                                Err(error) => panic!("handshake finish: {error:?}"),
                            }
                        }
                        let Some(&handle) = server.handler().established.first() else {
                            break 'pending;
                        };
                        let active = server
                            .inspect(handle)
                            .expect("live connection route")
                            .2
                            .peer_route();
                        if phase == 1 {
                            assert_eq!(active, Some(Peer::relayed(physical, original)));
                            let notice = bytes::notice_with_id(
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
                            let packet = client.packet(&frames).expect("non-probing 1RTT packet");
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
                        } else if phase == 3 && active == Some(Peer::relayed(physical, changed)) {
                            server
                                .with_conn(step.now(), handle, |conn| {
                                    conn.expect("migrated connection")
                                        .try_datagram(b"migrated".to_vec())
                                })
                                .expect("application output");
                            phase = 4;
                        }
                        if seen {
                            assert_eq!(active, Some(Peer::relayed(physical, changed)));
                            assert_eq!(server.handler().created.len(), 1);
                            assert!(
                                server.handler().received.is_empty(),
                                "{:?}",
                                server.handler().received
                            );
                            assert_eq!(server.handler().certificates, 0);
                            assert!(
                                server.handler().socket_failures.is_none(),
                                "{:?}",
                                server.handler().socket_failures
                            );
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
        },
        |result| result.expect("driver retirement"),
    );
    teardown.verify().expect("native retirement");
}
