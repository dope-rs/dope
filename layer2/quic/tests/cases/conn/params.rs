use crate::common::{
    protocol,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    suite::peers::{cid::handshake, packet, tls::Auth},
};
use dope::{
    core::{
        driver::route::Id,
        executor::{Build as _, session},
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        self,
        life::options::{self, Options},
    },
    errors,
    proto::param,
    runtime::{endpoint::server, receive},
    wire::{
        packet::cid,
        varint::{self, VarInt},
    },
};
use dope_test::{
    alloc::Tracker,
    harness::{peer::udp::Socket, scenario::TIMEOUT},
};
use o3::depot::array::sorted;
use std::{sync::Arc, time::Duration};

#[test]
fn role_fields_no_alloc() {
    let [local, original, retry] =
        [0x11, 0x22, 0x33].map(|byte| cid::Id::try_from([byte; 20]).expect("maximum-length CID"));
    let token = [0x44; 16];
    let mut wire = Vec::with_capacity(param::Codec::MAX_ENCODED_LEN);
    let span = Tracker::begin();
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_527))
        .try_build()
        .expect("transport parameters");
    params
        .bind_client(&local)
        .encode(&mut wire)
        .expect("client encoding");
    let client = param::Codec::decode(&wire).expect("client parameters");
    wire.clear();
    params
        .bind_server(&local, &original, Some(&retry), Some(&token))
        .encode(&mut wire)
        .expect("server encoding");
    let server = param::Codec::decode(&wire).expect("server parameters");
    assert_eq!(span.finish().allocations, 0);

    for (decoded, original, retry, reset) in [
        (&client, None, None, None),
        (&server, Some(&original), Some(&retry), Some(token)),
    ] {
        let identity = decoded.identity();
        assert!(identity.initial() == Some(&local));
        assert!(identity.original() == original);
        assert!(identity.retry() == retry);
        assert_eq!(identity.reset(), reset);
        assert_eq!(decoded.flow().datagram(), Some(65_527));
    }
}

#[test]
fn options_no_alloc() {
    let span = Tracker::begin();
    let mut input = options::Config::default();
    input.dgrams.pending = 8;
    let options = Options::try_from(input).expect("connection options");
    assert_eq!(span.finish().allocations, 0);
    assert!(options.params() == &param::Set::default());
}

#[test]
fn counts_distinct_ids() {
    let mut wire = Vec::new();
    for index in 0..=param::Codec::MAX_COUNT {
        let id = VarInt::new(31 * index as u64 + 27).expect("reserved ID");
        protocol::push(&mut wire, id, &[]).expect("reserved parameter");
    }
    let mut ids = (1000..).filter(|id| (id - 27) % 31 != 0);
    for id in ids.by_ref().take(param::Codec::MAX_COUNT) {
        protocol::push(&mut wire, VarInt::new(id).expect("ID"), &[]).expect("empty parameter");
    }
    assert!(param::Codec::decode(&wire).is_ok());
    let next = ids.next().expect("next ID");
    protocol::push(&mut wire, VarInt::new(next).expect("ID"), &[]).expect("overflow parameter");
    assert_eq!(
        param::Codec::decode(&wire).err(),
        Some(param::Error::Id(sorted::Error::Full {
            value: next,
            capacity: param::Codec::MAX_COUNT,
        }))
    );

    wire.clear();
    for _ in 0..2 {
        protocol::push(&mut wire, VarInt::from_u16(1000), &[]).expect("duplicate parameter");
    }
    assert_eq!(
        param::Codec::decode(&wire).err(),
        Some(param::Error::Id(sorted::Error::Duplicate {
            value: 1000,
            existing: 1000,
        }))
    );
}

#[test]
fn reports_wire_errors() {
    for (wire, expected) in [
        (
            &[0x40][..],
            param::Error::VarInt(varint::Error::Underflow {
                actual: 1,
                required: 2,
            }),
        ),
        (
            &[0x1b][..],
            param::Error::VarInt(varint::Error::Underflow {
                actual: 0,
                required: 1,
            }),
        ),
        (
            &[0x1b, 0, 0x20, 2, 0][..],
            param::Error::Underflow {
                offset: 4,
                required: 2,
                remaining: 1,
            },
        ),
        (
            &[0x0a, 1, 21, 0x03, 2, 0x44, 0xaf][..],
            param::Error::OutOfRange {
                id: 3,
                value: 1199,
                minimum: 1200,
                maximum: VarInt::MAX,
            },
        ),
    ] {
        assert_eq!(param::Codec::decode(wire).err(), Some(expected));
    }
}

#[test]
fn stream_count_bounds() {
    let limit = 1_u64 << 60;
    for (id, counts) in [(8, (limit, 0)), (9, (0, limit))] {
        let mut wire = [id, 8, 0xd0, 0, 0, 0, 0, 0, 0, 0];
        let decoded = param::Codec::decode(&wire).expect("maximum stream count");
        assert_eq!(
            (decoded.flow().bidi_count(), decoded.flow().uni_count()),
            counts
        );
        wire[9] = 1;
        assert_eq!(
            param::Codec::decode(&wire).err(),
            Some(param::Error::OutOfRange {
                id: u64::from(id),
                value: limit + 1,
                minimum: 0,
                maximum: limit,
            })
        );
    }
}

#[test]
fn preferred_address_length() {
    let length = |actual, minimum, maximum| param::Error::Length {
        id: 0x0d,
        actual,
        minimum,
        maximum,
    };
    let mut wire = Vec::new();
    for (cid, len, error) in [
        (1, 42, None),
        (20, 61, None),
        (8, 24, Some(length(24, 42, 61))),
        (0, 41, Some(param::Error::PreferredCidLength { actual: 0 })),
        (
            21,
            62,
            Some(param::Error::PreferredCidLength { actual: 21 }),
        ),
        (20, 60, Some(length(60, 61, 61))),
        (20, 62, Some(length(62, 61, 61))),
    ] {
        let mut value = protocol::PREFERRED;
        value[24] = cid;
        wire.clear();
        protocol::push(&mut wire, VarInt::from_u8(0x0d), &value[..len]).expect("preferred address");
        let span = Tracker::begin();
        let result = param::Codec::decode(&wire);
        assert_eq!(span.finish().allocations, 0);
        assert_eq!(result.err(), error);
    }
}

#[test]
fn preferred_server_only() {
    let (client, config, _) = protocol::configs::<0x65, 8>().expect("TLS");
    let id = cid::Id::try_from(packet::CID).expect("connection ID");
    let params = param::Set::default();
    let mut wire = Vec::new();
    params
        .bind_client(&id)
        .encode(&mut wire)
        .expect("client parameters");
    protocol::push(&mut wire, VarInt::from_u8(0x0d), &protocol::PREFERRED[..49])
        .expect("server-only parameter");
    let mut peer = packet::Session::try_parts(Arc::new(client), id, id, wire).expect("peer TLS");
    let initial = peer.initial().expect("client Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        BIND,
        config,
        Options::try_from(params).expect("options"),
        ENDPOINT,
    )
    .expect("server plan");
    let settings = Events::settings(32, plan.as_ref()).expect("endpoint claims");
    let socket = Socket::bind(BIND).expect("client socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown").split();
    let mut teardown = Teardown::new([Id::fixed::<0>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(2))
                .expect("deadline");
            let endpoint = plan.bind(Auth::default(), core.driver()).expect("endpoint");
            let remote = endpoint.local_addr();
            session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                handshake(app, &mut peer, &socket, remote, &initial, deadline)
                    .expect("peer exchange");
                loop {
                    let mut turn = app.turn(()).expect("parameter admission");
                    if let Some((endpoint, step)) = turn.step() {
                        assert!(!deadline.is_due(step.now()), "parameter deadline");
                        if let Some(error) = endpoint.handler().errors.first() {
                            assert!(matches!(
                                error,
                                errors::Receive::Packet(conn::Error::TransportParameterMismatch)
                            ));
                            let _ = turn.finish().expect("finish rejection turn");
                            break;
                        }
                    }
                    turn.wait((), Duration::from_millis(10))
                        .expect("parameter wait");
                }
                stop.fire().expect("shutdown");
                app.run(TIMEOUT).map(|_| ())
            })
            .expect("native retirement")
            .expect("application");
        },
        |result| result.expect("driver retirement"),
    );
    teardown.verify().expect("endpoint retirement");
}
