pub mod common;

use common::{
    peer,
    receive::copied::{App, Capture},
    recovery,
    retry::{BIND, ENDPOINT, Events as DriverEvents},
    runtime::gso::{self, Events},
    suite::peers::tls,
};
use dope::{
    core::{
        driver::{life::domain, route::Id as RouteId},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{life::options::Options, stream::event::Item},
    errors::Code,
    proto::param,
    runtime::{
        endpoint::{client, server},
        receive,
    },
    stream::Recv as _,
};
use dope_test::{alloc::Tracker, harness::scenario::TIMEOUT};
use o3::buffer::Residency as _;
use std::{num::NonZero, time::Duration};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn moves_received_owner() {
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(2)
        .try_build()
        .expect("bounded receive parameters");
    let options = || {
        Options::builder()
            .params(params.clone())
            .recv_parts(1)
            .try_build()
            .expect("one reusable receive node")
    };
    let (signing, key) = peer::raw(0x56).expect("raw identity");
    let serve = server::Plan::<0, receive::Adaptive>::new(
        BIND,
        signing.server().expect("server TLS"),
        options(),
        ENDPOINT,
    )
    .expect("receiver plan");
    let dial = client::Plan::<1>::new(BIND, ENDPOINT).expect("sender plan");
    let authority = tls::client(key).expect("client authority");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(
        source,
        DriverEvents::settings(32, (serve.as_ref(), dial.as_ref())).expect("native claims"),
    );
    let mut teardown = recovery::Teardown::new([RouteId::fixed::<0>(), RouteId::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    generation.run(&mut native, (), (), |(), _, core| {
let mut server_events = Capture::default();
let mut client_events = Events::default();
        let bound: Bound<Span> = Duration::from_secs(5).into();
        let (server, client) = {
            let driver = core.driver();
            (serve.bind(&mut server_events, driver).expect("receiver endpoint"),
                dial.bind(&mut client_events, driver).expect("sender endpoint"))
        };
        let remote = server.local_addr();
        let mut completion = session::Completion::new();
        core.with_quiesce(&mut completion, App { server, client }, TIMEOUT, |app| {
            let client = loop {
                let mut turn = app.turn(bound).expect("connect turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let handle = endpoints.client.connect_with(step.now(), remote, &authority,
                        options(), gso::CID.to_vec()).expect("client connection");
                    let _ = turn.finish().expect("finish connection");
                    break handle;
                }
                turn.wait(bound, Duration::from_millis(10)).expect("connection wait");
            };
            let server = loop {
                let mut turn = app.turn(bound).expect("handshake turn");
                if let Some((endpoints, _)) = turn.step() {
                    if let Some(server) = endpoints.server.handler().ready {
                        let (_, _, left) = endpoints.client.inspect(client).expect("sender");
                        let (_, _, right) = endpoints.server.inspect(server).expect("receiver");
                        if left.is_ready() && right.is_ready() {
                            assert_eq!(endpoints.client.handler().established.as_slice(), [client]);
                            let _ = turn.finish().expect("finish handshake");
                            break server;
                        }
                    }
                }
                turn.wait(bound, Duration::from_millis(10)).expect("handshake wait");
            };
            for (ordinal, payload) in [b"owned", b"again"].into_iter().enumerate() {
                let id = loop {
                    let mut turn = app.turn(bound).expect("send turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let id = endpoints.client.with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("sender access");
                            let stream = conn.open_uni().expect("negotiated stream");
                            assert_eq!(stream.id().number(), ordinal as u64);
                            conn.send(stream, payload).expect("stream credit");
                            if ordinal == 0 { conn.finish(stream).expect("stream FIN"); }
                            stream.id()
                        });
                        let _ = turn.finish().expect("finish payload admission");
                        break id;
                    }
                    turn.wait(bound, Duration::from_millis(10)).expect("send wait");
                };
                let held = loop {
                    let mut turn = app.turn(bound).expect("owner receive turn");
                    let received = if let Some((mut endpoints, step)) = turn.step() {
                        endpoints.server.with_conn(step.now(), server, |connection| {
                            let mut conn = connection.expect("receiver access");
                            while let Some(event) = conn.poll_event() {
                                match event {
                                    Item::Writable => {},
                                    Item::Readable { id: stream } => {
                                        assert_eq!(stream.id(), id);
                                        if ordinal == 0 {
                                            let (bytes, moved) = Tracker::activity(|| Tracker::fail_after(0,
                                                || conn.recv_buffer(stream).expect("received owner")));
                                            assert_eq!(bytes.as_ref(), payload);
                                            assert_eq!((moved.allocations, moved.deallocations), (0, 0));
                                            assert!(conn.is_recv_eof(stream));
                                            assert!(conn.recv_buffer(stream).is_none());
                                            drop(bytes);
                                            return Some(None);
                                        }
                                        let held = Tracker::fail_after(0, || {
                                            conn.hold(stream).expect("held prefix").detach(&mut conn)
                                        });
                                        return Some(Some(held));
                                    },
                                    _ => panic!("receive event"),
                                }
                            }
                            None
                        })
                    } else { None };
                    if let Some(held) = received {
                        let _ = turn.finish().expect("finish received owner");
                        break held;
                    }
                    turn.wait(bound, Duration::from_millis(10)).expect("owner receive wait");
                };
                if let Some(held) = held {
                    for reset in [false, true] {
                        loop {
                            let mut turn = app.turn(bound).expect("tail admission turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                endpoints.client.with_conn(step.now(), client, |connection| {
                                    let mut conn = connection.expect("sender access");
                                    let stream = conn.resolve_send(id).expect("bound sender");
                                    if reset { conn.reset(stream, Code::ZERO).expect("stream reset"); }
                                    else { conn.send(stream, b"tail").expect("unread tail"); }
                                });
                                let _ = turn.finish().expect("finish tail admission");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("tail admission wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("tail delivery turn");
                            let delivered = if let Some((mut endpoints, step)) = turn.step() {
                                endpoints.server.with_conn(step.now(), server, |connection| {
                                    let mut conn = connection.expect("receiver access");
                                    while let Some(event) = conn.poll_event() {
                                        match event {
                                            Item::Writable => {},
                                            Item::Readable { id: stream } => {
                                                assert_eq!(stream.id(), id);
                                                assert!(!reset, "tail observed before reset admission");
                                                return true;
                                            },
                                            Item::Reset { id: stream, error_code } => {
                                                assert!(reset);
                                                assert_eq!(stream.id(), id);
                                                assert_eq!(error_code, Code::ZERO);
                                                return true;
                                            },
                                            _ => panic!("tail event"),
                                        }
                                    }
                                    false
                                })
                            } else { false };
                            if delivered {
                                let _ = turn.finish().expect("finish tail observation");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10)).expect("tail delivery wait");
                        }
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("held release turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints.server.with_conn(step.now(), server, |connection| {
                                let mut conn = connection.expect("receiver access");
                                let stream = conn.resolve_recv(id).expect("bound receiver");
                                assert!(!conn.is_recv_eof(stream));
                                let (bytes, moved) = Tracker::activity(|| Tracker::fail_after(0, || {
                                    let mut empty = Vec::new();
                                    assert_eq!(conn.recv(stream, &mut empty), Ok(0));
                                    assert!(empty.is_empty());
                                    let held = held.rebind(&mut conn).map_err(|error| error.kind())
                                        .expect("original receive owner");
                                    assert_eq!(held.as_ref(), payload);
                                    let (bytes, mut credit) = held.into_parts();
                                    let resident = bytes.resident();
                                    let bytes = bytes.into_suffix(2);
                                    assert_eq!(bytes.resident(), resident);
                                    let prefix = credit.take_prefix(NonZero::new(2).expect("nonzero"))
                                        .expect("delivered prefix");
                                    assert_eq!((prefix.len(), credit.len()), (2, bytes.len()));
                                    prefix.release(&mut conn);
                                    credit.release(&mut conn);
                                    assert!(conn.resident_handle(id).is_none());
                                    bytes
                                }));
                                assert_eq!(bytes.as_ref(), &payload[2..]);
                                assert_eq!((moved.allocations, moved.deallocations), (0, 0));
                                assert!(conn.is_recv_eof(stream));
                                assert!(conn.recv_buffer(stream).is_none());
                                drop(bytes);
                            });
                            let _ = turn.finish().expect("finish released owner");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10)).expect("held release wait");
                    }
                }
            }
            loop {
                let mut turn = app.turn(bound).expect("final observation turn");
                if let Some((endpoints, _)) = turn.step() {
                    let events = endpoints.server.handler();
                    assert!(events.certificates.is_empty(), "{:?}", events.certificates);
                    assert_eq!(events.released, 0);
                    assert!(endpoints.client.handler().transmitted.is_empty());
                    assert!(endpoints.client.handler().received.is_none(), "{:?}", endpoints.client.handler().received);
assert!(endpoints.client.handler().receive_error.is_none(), "{:?}", endpoints.client.handler().receive_error);
assert!(endpoints.client.handler().rejected.is_none(), "{:?}", endpoints.client.handler().rejected);
assert!(endpoints.client.handler().failed.is_none());
                    let _ = turn.finish().expect("finish final observations");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10)).expect("final observation wait");
            }
            stop.fire().expect("shutdown");
            app.run_for(TIMEOUT).map(|_| ())
        }).expect("session retirement").expect("native application");
assert!(server_events.received.is_none(), "{:?}", server_events.received);
assert!(server_events.transmitted.is_none(), "{:?}", server_events.transmitted);
assert!(server_events.receive_error.is_none(), "{:?}", server_events.receive_error);
assert!(server_events.rejected.is_none(), "{:?}", server_events.rejected);
assert!(server_events.failed.is_none());
assert!(client_events.received.is_none(), "{:?}", client_events.received);
assert!(client_events.receive_error.is_none(), "{:?}", client_events.receive_error);
assert!(client_events.rejected.is_none(), "{:?}", client_events.rejected);
assert!(client_events.transmitted.is_empty(), "{:?}", client_events.transmitted);
assert!(client_events.failed.is_none());
    }, &mut teardown).as_ref().map_err(|error| error.cause()).expect("driver retirement");
    teardown.verify().expect("native retirement");
}
