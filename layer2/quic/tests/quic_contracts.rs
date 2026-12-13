use dope_quic::{
    conn::{id, scope::Access},
    runtime::{
        endpoint::{self, owner, udp},
        mux::{auth, router::Set},
    },
    stream::Recv,
};

mod cases;
pub mod common;

use common::runtime::Error;
use dope::core::executor::session;
use dope_test::alloc::Tracker;
use dope_test::harness::Executor;
use o3::buffer::pool::borrowed::Frozen;
use std::fmt::Debug;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[track_caller]
fn assert_live<'d, A: auth::Mode<'d, ID>, C, const ID: u8, B: Recv, T>(
    set: Set<'_, 'd, A, C, ID, B>,
    handle: id::Handle<A::Identity, ID>,
    action: impl FnOnce(Access<'_, 'd, ID, B>) -> T,
) -> T {
    set.run(handle, |found| found.map(|(_, conn)| action(conn)))
        .expect("live QUIC connection")
}

type Host<
    'd,
    const ID: u8,
    H,
    B = Vec<u8>,
    A = endpoint::Idle,
    M = owner::Owned,
    Q = Frozen<'d>,
    U = udp::Off,
> = endpoint::Endpoint<'d, ID, endpoint::Bundle<H, A, M, endpoint::Native<'d, ID, H, B, Q, U>>>;

type EndpointSession<T> = Result<Result<T, session::Error<T>>, Error>;

fn assert_session<T: Debug>(native: Result<EndpointSession<T>, String>) -> T {
    native
        .expect("QUIC driver creation and retirement")
        .expect("QUIC endpoint setup")
        .expect("QUIC session retirement")
}

#[test]
fn initial_after_handshake() {
    use common::peer::Initial;
    use dope_quic::wire::{packet::long::Admission, varint::VarInt};

    let dcid = [7; 8];
    let mut wire = vec![0xe0, 0, 0, 0, 1, 8];
    wire.extend_from_slice(&dcid);
    wire.push(0);
    let length = 1200 - wire.len() - 2;
    wire.extend_from_slice(VarInt::from_usize(length).expect("length").pack().as_ref());
    wire.resize(1200, 0);
    assert!(Admission::try_new(wire.as_slice()).is_err());
    let initial = Initial::new(&dcid, &[3; 8], 0)
        .token(b"next")
        .seal(&[0])
        .expect("Initial");
    wire.extend_from_slice(&initial);
    let selected = Admission::try_new(wire.as_slice()).expect("coalesced Initial");
    assert_eq!(selected.token(), b"next");
    assert_eq!(selected.scid().into_slice(), &[3; 8]);
    assert_eq!(selected.into_inner().len(), wire.len());
}

#[test]
fn probes_while_streaming() {
    use common::{
        peer, recovery, retry,
        runtime::ice::{Discovery, Peers},
        suite::peers::tls,
    };
    use dope::{
        core::{
            Errno,
            driver::route::Id,
            executor::drive::clock::{Bound, Span},
        },
        manifold::network::datagram::{RejectCause, send::Outcome},
    };
    use dope_quic::runtime::endpoint::config::Config;
    use dope_quic::{
        conn::life::options::Options,
        proto::{param, path::Peer},
        runtime::{
            endpoint::{client, server},
            receive,
        },
    };
    use dope_test::harness::scenario::TIMEOUT;
    use o3::depot::{capacity::Count, queue::ring};
    use std::time::Duration;

    let params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(2)
        .try_build()
        .expect("stream credits");
    let identity = |seed| {
        let (signer, pin) = peer::raw(seed).expect("peer identity");
        (
            signer.server().expect("TLS server"),
            tls::client(pin).expect("peer trust"),
        )
    };
    let (tls_a, auth_a) = identity(0x46);
    let (tls_b, auth_b) = identity(0x47);
    let options = || Options::try_from(params.clone()).expect("endpoint options");
    let config = Config {
        max_conns: 2,
        outgoing_capacity: 8,
        packet_buffer_bytes: 2048,
        ..retry::ENDPOINT
    };
    let first = server::Plan::<0, receive::Copied>::new(retry::BIND, tls_a, options(), config)
        .expect("first plan");
    let second = server::Plan::<2, receive::Copied>::new(retry::BIND, tls_b, options(), config)
        .expect("second plan");
    let client = client::Plan::<1>::new(retry::BIND, config).expect("client plan");
    let settings = retry::Events::settings(64, (client.as_ref(), first.as_ref(), second.as_ref()))
        .expect("driver resources");
    let results = ring::Pool::try_new(Count::new(32)).expect("completion storage");
    recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>(), Id::fixed::<2>()])
        .try_run(Executor((), settings), |core, [a, b, c], seeds| {
            let driver = core.driver();
            let deadline = driver
                .driver_ref()
                .clock()
                .now()
                .try_add(TIMEOUT)
                .expect("deadline");
            let first = first
                .bind(tls::Auth::default(), driver, seeds.0, a)
                .expect("first server");
            let second = second
                .with_udp(Discovery::new(&results))
                .bind(tls::Auth::default(), driver, seeds.2, c)
                .expect("second server");
            let client = client
                .with_udp(Discovery::new(&results))
                .bind(tls::Auth::default(), driver, seeds.1, b)
                .expect("client");
            let local = client.local_addr();
            let serving = first.local_addr();
            let other = second.local_addr();
            let bound: Bound<Span> = TIMEOUT.into();
            session::PROPAGATE.run(
                core,
                Peers {
                    first,
                    second,
                    client,
                },
                TIMEOUT,
                |app| {
                    let mut primary = None;
                    let mut stream = None;
                    let mut received = Vec::new();
                    let mut started = false;
                    let mut replied = false;
                    let mut answered = false;
                    let mut next_id = None;
                    let mut admitted = 0u32;
                    let mut settled = 0u32;
                    loop {
                        let mut turn = app.turn(bound).expect("driver turn");
                        if let Some((mut peers, step)) = turn.step() {
                            let now = step.now();
                            assert!(
                                !deadline.is_due(now),
                                "stream {received:?}, admitted {admitted:x}, settled {settled:x}"
                            );
                            let client = &mut peers.client;
                            let first = &mut peers.first;
                            let second = &mut peers.second;
                            let h = *primary.get_or_insert_with(|| {
                                client
                                    .connect(now, serving, &auth_a, params.clone(), vec![0x41; 8])
                                    .expect("first connection")
                            });
                            if let Some(remote) = first.handler().ready
                                && client.handler().ready.is_some()
                            {
                                let id = *stream.get_or_insert_with(|| {
                                    assert_live(client.connections(now), h, |mut conn| {
                                        let stream = conn.sender().open_uni().expect("open stream");
                                        conn.sender().send(stream, b"a").expect("first byte");
                                        stream.id()
                                    })
                                });
                                assert_live(first.connections(now), remote, |mut conn| {
                                    assert_eq!(
                                        conn.view().path().ingress().peer().map(Peer::addr),
                                        Some(local)
                                    );
                                    if let Ok(read) = conn.registry().resolve_recv(id)
                                        && let Some(bytes) = conn.receiver().recv(read, ())
                                    {
                                        received.extend(bytes);
                                    }
                                });
                                let mut next = None;
                                if received == b"a" && !started {
                                    started = true;
                                    for key in 0..=10u8 {
                                        let buffer = if key == 0 {
                                            vec![0; 65_508]
                                        } else {
                                            vec![0, 1]
                                        };
                                        let address = buffer.as_ptr();
                                        let packet = client
                                            .udp()
                                            .packet(key, buffer)
                                            .expect("completion slot");
                                        match client.try_send_to(other, packet) {
                                            Ok(()) => admitted |= 1 << key,
                                            Err(rejected) => {
                                                assert_eq!(
                                                    rejected.cause(),
                                                    RejectCause::QueueFull
                                                );
                                                let (packet, _) = rejected.into_parts();
                                                let (buffer, receipt) = packet.into_parts();
                                                assert_eq!(buffer.as_ptr(), address);
                                                assert_eq!(receipt.key, key);
                                                drop(receipt.slot);
                                                break;
                                            }
                                        }
                                    }
                                    assert!((3..1 << 10).contains(&admitted));
                                    assert!(
                                        results.is_empty(),
                                        "admission cannot complete an operation"
                                    );
                                    next = Some(b"b");
                                }
                                if second.udp().received[0] == Some(local) && !replied {
                                    assert!(second.is_empty());
                                    let packet = second
                                        .udp()
                                        .packet(12, vec![0, 2])
                                        .expect("completion slot");
                                    second
                                        .try_send_to(local, packet)
                                        .map_err(|err| err.cause())
                                        .expect("reciprocal challenge");
                                    admitted |= 1 << 12;
                                    replied = true;
                                }
                                if client.udp().received[1] == Some(other) && !answered {
                                    let packet = client
                                        .udp()
                                        .packet(13, vec![0, 3])
                                        .expect("completion slot");
                                    client
                                        .try_send_to(other, packet)
                                        .map_err(|err| err.cause())
                                        .expect("confirm path");
                                    admitted |= 1 << 13;
                                    answered = true;
                                }
                                while let Some(((key, result), lease)) = results.take_front() {
                                    drop(lease);
                                    assert_ne!(admitted & (1 << key), 0);
                                    assert_eq!(settled & (1 << key), 0);
                                    if key == 0 {
                                        assert!(matches!(
                                            result,
                                            Outcome::Failed(Errno::MESSAGE_TOO_LONG)
                                        ));
                                    } else {
                                        assert!(
                                            matches!(result, Outcome::Sent(n) if n.into_raw() == 2)
                                        );
                                    }
                                    settled |= 1 << key;
                                }
                                if next_id.is_none()
                                    && second.udp().received[2] == Some(local)
                                    && received == b"ab"
                                    && settled == admitted
                                {
                                    assert!(second.udp().duplicates > 0);
                                    assert_eq!(client.local_addr(), local);
                                    next_id = Some(
                                        client
                                            .connect(
                                                now,
                                                other,
                                                &auth_b,
                                                params.clone(),
                                                vec![0x42; 8],
                                            )
                                            .expect("checked second connection"),
                                    );
                                    next = Some(b"c");
                                }
                                if let Some(bytes) = next {
                                    assert_live(client.connections(now), h, |mut conn| {
                                        let stream = conn
                                            .registry()
                                            .resolve_send(id)
                                            .expect("original stream");
                                        conn.sender().send(stream, bytes).expect("stream progress");
                                    });
                                }
                                if let Some(remote) = second.handler().ready
                                    && client.handler().ready == next_id
                                    && received == b"abc"
                                {
                                    assert_eq!(client.len(), 2);
                                    let (_, _, path) =
                                        second.inspect(remote).expect("second QUIC connection");
                                    assert_eq!(
                                        path.path().ingress().peer().map(Peer::addr),
                                        Some(local)
                                    );
                                    break;
                                }
                            }
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("native I/O");
                    }
                },
            )
            .expect("native endpoint retirement");
        })
        .expect("driver retirement")
        .expect("all three native routes retired");
}
