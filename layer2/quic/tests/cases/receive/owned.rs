use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, until, wait_for};
use crate::common::{
    peer,
    receive::copied::{App, Capture},
    recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::gso,
    suite::peers::tls,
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
    conn::{
        life::options::{self, Options},
        stream::event::Item,
    },
    errors::Code,
    proto::param,
    runtime::{
        endpoint::{client, server},
        receive,
    },
    stream::Recv as _,
};
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, harness::scenario::TIMEOUT};
use o3::buffer::Residency as _;
use std::{num::NonZero, time::Duration};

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
        let mut draft: options::Config = Default::default();
        draft.path.params = params.clone();
        draft.streams.receive_segments = 1;
        Options::try_from(draft).expect("one reusable receive node")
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
    let auth = tls::client(key).expect("client authority");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let settings = Events::settings(32, (serve.as_ref(), dial.as_ref())).expect("native claims");
    recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()])
        .try_run(Executor(source, settings), |core| {
            let mut srv_log = Capture::default();
            let mut cli_log = gso::Events::default();
            let bound: Bound<Span> = Duration::from_secs(5).into();
            let (server, client) = {
                let driver = core.driver();
                (
                    serve.bind(&mut srv_log, driver).expect("receiver endpoint"),
                    dial.bind(&mut cli_log, driver).expect("sender endpoint"),
                )
            };
            let remote = server.local_addr();
            PROPAGATE
                .run_for(core, App { server, client }, TIMEOUT, |app| {
                    let client = once(app, bound, WAIT, |Step(mut peers, step)| {
                        peers
                            .client
                            .connect(step.now(), remote, &auth, options(), gso::CID.to_vec())
                            .expect("client connection")
                    })
                    .expect("connect");
                    let server = until(app, bound, WAIT, |Step(peers, _)| {
                        if let Some(server) = peers.server.handler().ready {
                            let (_, _, left) = peers.client.inspect(client).expect("sender");
                            let (_, _, right) = peers.server.inspect(server).expect("receiver");
                            if left.output().lifecycle.state.is_ready()
                                && right.output().lifecycle.state.is_ready()
                            {
                                assert_eq!(peers.client.handler().established.as_slice(), [client]);
                                return Some(server);
                            }
                        }
                        None
                    })
                    .expect("handshake");
                    for (ordinal, payload) in [b"owned", b"again"].into_iter().enumerate() {
                        let id = once(app, bound, WAIT, |Step(mut peers, step)| {
                            assert_live(peers.client.connections(step.now()), client, |mut conn| {
                                let stream = conn.sender().open_uni().expect("negotiated stream");
                                assert_eq!(stream.id().number(), ordinal as u64);
                                conn.sender().send(stream, payload).expect("stream credit");
                                if ordinal == 0 {
                                    conn.sender().finish(stream).expect("stream FIN");
                                }
                                stream.id()
                            })
                        })
                        .expect("send");
                        let held = until(app, bound, WAIT, |Step(mut peers, step)| {
                            assert_live(peers.server.connections(step.now()), server, |mut conn| {
                                while let Some(event) = conn.receiver().poll_event() {
                                    match event {
                                        Item::Writable => {}
                                        Item::Readable { id: stream } => {
                                            assert_eq!(stream.id(), id);
                                            if ordinal == 0 {
                                                let (bytes, moved) = Tracker::activity(|| {
                                                    Tracker::fail_after(0, || {
                                                        conn.receiver()
                                                            .recv(stream, ())
                                                            .expect("received owner")
                                                    })
                                                });
                                                assert_eq!(bytes.as_ref(), payload);
                                                assert_eq!(
                                                    (moved.allocations, moved.deallocations),
                                                    (0, 0)
                                                );
                                                assert!(conn.registry().is_recv_eof(stream));
                                                assert!(conn.receiver().recv(stream, ()).is_none());
                                                drop(bytes);
                                                return Some(None);
                                            }
                                            let held = Tracker::fail_after(0, || {
                                                conn.receiver()
                                                    .hold(stream)
                                                    .expect("held prefix")
                                                    .detach(&mut conn)
                                            });
                                            return Some(Some(held));
                                        }
                                        _ => panic!("receive event"),
                                    }
                                }
                                None
                            })
                        })
                        .expect("owner receive turn");
                        if let Some(held) = held {
                            for reset in [false, true] {
                                once(app, bound, WAIT, |Step(mut peers, step)| {
                                    assert_live(
                                        peers.client.connections(step.now()),
                                        client,
                                        |mut conn| {
                                            let stream = conn
                                                .registry()
                                                .resolve_send(id)
                                                .expect("bound sender");
                                            if reset {
                                                conn.sender()
                                                    .reset(stream, Code::ZERO, &mut ())
                                                    .expect("stream reset");
                                            } else {
                                                conn.sender()
                                                    .send(stream, b"tail")
                                                    .expect("unread tail");
                                            }
                                        },
                                    );
                                })
                                .expect("tail admission");
                                wait_for(app, bound, WAIT, |Step(mut peers, step)| {
                                    assert_live(
                                        peers.server.connections(step.now()),
                                        server,
                                        |mut conn| {
                                            while let Some(event) = conn.receiver().poll_event() {
                                                match event {
                                                    Item::Writable => {}
                                                    Item::Readable { id: stream } => {
                                                        assert_eq!(stream.id(), id);
                                                        assert!(
                                                            !reset,
                                                            "tail observed before reset admission"
                                                        );
                                                        return true;
                                                    }
                                                    Item::Reset {
                                                        id: stream,
                                                        error_code: code,
                                                    } => {
                                                        assert!(reset);
                                                        assert_eq!(stream.id(), id);
                                                        assert_eq!(code, Code::ZERO);
                                                        return true;
                                                    }
                                                    _ => panic!("tail event"),
                                                }
                                            }
                                            false
                                        },
                                    )
                                })
                                .expect("tail delivery turn")
                            }
                            once(app, bound, WAIT, |Step(mut peers, step)| {
                                assert_live(
                                    peers.server.connections(step.now()),
                                    server,
                                    |mut conn| {
                                        let stream = conn
                                            .registry()
                                            .resolve_recv(id)
                                            .expect("bound receiver");
                                        assert!(!conn.registry().is_recv_eof(stream));
                                        let (bytes, moved) = Tracker::activity(|| {
                                            Tracker::fail_after(0, || {
                                                let mut empty = Vec::new();
                                                assert_eq!(
                                                    conn.receiver().recv(stream, &mut empty),
                                                    Ok(0)
                                                );
                                                assert!(empty.is_empty());
                                                let held = held
                                                    .rebind(&mut conn)
                                                    .map_err(|error| error.kind())
                                                    .expect("original receive owner");
                                                assert_eq!(held.as_ref(), payload);
                                                let (bytes, mut credit) = held.into_parts();
                                                let resident = bytes.resident();
                                                let bytes = bytes.into_suffix(2);
                                                assert_eq!(bytes.resident(), resident);
                                                let prefix = credit
                                                    .take_prefix(NonZero::new(2).expect("nonzero"))
                                                    .expect("delivered prefix");
                                                assert_eq!(
                                                    (prefix.len(), credit.len()),
                                                    (2, bytes.len())
                                                );
                                                prefix.release(&mut conn);
                                                credit.release(&mut conn);
                                                assert!(conn.registry().handle(id).is_none());
                                                bytes
                                            })
                                        });
                                        assert_eq!(bytes.as_ref(), &payload[2..]);
                                        assert_eq!(
                                            (moved.allocations, moved.deallocations),
                                            (0, 0)
                                        );
                                        assert!(conn.registry().is_recv_eof(stream));
                                        assert!(conn.receiver().recv(stream, ()).is_none());
                                        drop(bytes);
                                    },
                                );
                            })
                            .expect("held release");
                        }
                    }
                    once(app, bound, WAIT, |Step(peers, _)| {
                        let events = peers.server.handler();
                        assert!(events.certificates.is_empty(), "{:?}", events.certificates);
                        assert_eq!(events.released, 0);
                        assert!(peers.client.handler().transmitted.is_empty());
                        assert!(
                            peers.client.handler().error.is_none(),
                            "{:?}",
                            peers.client.handler().error
                        );
                    })
                    .expect("final observation");
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session retirement")
                .expect("native application");
            assert!(srv_log.received.is_none(), "{:?}", srv_log.received);
            assert!(srv_log.transmitted.is_none(), "{:?}", srv_log.transmitted);
            assert!(
                srv_log.receive_error.is_none(),
                "{:?}",
                srv_log.receive_error
            );
            assert!(srv_log.rejected.is_none(), "{:?}", srv_log.rejected);
            assert!(srv_log.failed.is_none());
            assert!(cli_log.error.is_none(), "{:?}", cli_log.error);
            assert!(cli_log.transmitted.is_empty(), "{:?}", cli_log.transmitted);
        })
        .expect("driver retirement")
        .expect("native retirement");
}
