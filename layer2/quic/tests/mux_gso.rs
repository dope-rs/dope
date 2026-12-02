pub mod common;

use common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events as DriverEvents},
    runtime::gso::{Events, Pair},
    suite::peers::tls,
};
use dope::{
    core::{
        driver::{life::domain, route::Id},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, life::options::Options},
    proto::param,
    runtime::{
        endpoint::{client, config::Config, server},
        mux::handler::Shape,
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use std::time::Duration;

#[test]
fn native_groups_keep_shapes_and_completed_storage() {
    for (connections, varied) in [(3usize, false), (4, true), (4, false)] {
        let (signing, public) = peer::raw(0x47).expect("identity");
        let params = param::Set::builder()
            .idle_ms(30_000)
            .udp_max(1200)
            .datagram(Some(65_535))
            .initial_data(1 << 20)
            .stream_uni(1 << 20)
            .uni_count(4)
            .try_build()
            .expect("transport parameters");
        let options = Options::builder()
            .params(params.clone())
            .max_pmtu(1200)
            .try_build()
            .expect("connection options");
        let limits = Config {
            max_conns: connections,
            outgoing_bytes_capacity: if connections == 4 && !varied {
                4 * (1200 + 16) + 1
            } else {
                1 << 20
            },
            packet_buffer_bytes: 1200,
            ..ENDPOINT
        };
        let serve = server::Plan::<0, receive::Copied>::new(
            BIND,
            signing.server().expect("server TLS"),
            options,
            limits,
        )
        .expect("server plan");
        let dial = client::Plan::<1>::new(BIND, limits).expect("client plan");
        let authority = tls::client(public).expect("client authority");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(
            source,
            DriverEvents::settings(32, (serve.as_ref(), dial.as_ref()))
                .expect("actual native claims"),
        );
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        let mut native = domain::Teardown::default();
        generation
            .run(
                &mut native,
                (),
                (),
                |(), _, core| {
                    let mut server_events = Events::default();
                    let mut client_events = Events::default();
                    let (server, client, bound) = {
                        let driver = core.driver();
                        let bound: Bound<Span> = Duration::from_secs(5).into();
                        let server = serve
                            .bind(&mut server_events, driver)
                            .expect("server endpoint");
                        let client = dial
                            .bind(&mut client_events, driver)
                            .expect("client endpoint");
                        (server, client, bound)
                    };
                    let remote = server.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, Pair { server, client }, TIMEOUT, |app| {
                        let handles = loop {
                            let mut turn = app.turn(bound).expect("connection turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                let handles = (0..connections)
                                    .map(|ordinal| {
                                        endpoints
                                            .client
                                            .connect(
                                                step.now(),
                                                remote,
                                                &authority,
                                                params.clone(),
                                                (ordinal as u64 + 1).to_be_bytes().to_vec(),
                                            )
                                            .expect("native connection")
                                    })
                                    .collect::<Vec<_>>();
                                let _ = turn.finish().expect("finish connections");
                                break handles;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("connection wait");
                        };
                        loop {
                            let mut turn = app.turn(bound).expect("handshake turn");
                            let ready = if let Some((endpoints, _)) = turn.step() {
                                endpoints.client.handler().established.len() == connections
                                    && endpoints.server.handler().established.len() == connections
                                    && handles.iter().all(|handle| {
                                        let (_, _, conn) = endpoints
                                            .client
                                            .inspect(*handle)
                                            .expect("established client");
                                        conn.is_ready()
                                            && [
                                                Epoch::Initial,
                                                Epoch::Handshake,
                                                Epoch::Application,
                                            ]
                                            .into_iter()
                                            .all(|epoch| conn.unacked(epoch) == 0)
                                    })
                                    && endpoints.server.handler().established.iter().copied().all(
                                        |handle| {
                                            let (_, _, conn) = endpoints
                                                .server
                                                .inspect(handle)
                                                .expect("established server");
                                            [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                                                .into_iter()
                                                .all(|epoch| conn.unacked(epoch) == 0)
                                        },
                                    )
                                    && endpoints.client.handler().settled.len()
                                        == endpoints.client.handler().accepted.len()
                                    && endpoints.server.handler().settled.len()
                                        == endpoints.server.handler().accepted.len()
                            } else {
                                false
                            };
                            if ready {
                                let _ = turn.finish().expect("finish handshake observations");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("handshake wait");
                        }
                        let rounds = if connections == 4 && !varied { 3 } else { 1 };
                        let mut previous = Vec::new();
                        for round in 0..rounds {
                            let lengths: Vec<_> = handles
                                .iter()
                                .enumerate()
                                .map(|(ordinal, _)| {
                                    if varied {
                                        1100 + ordinal
                                    } else if round == 1 {
                                        [0, 1, 2, 0][ordinal]
                                    } else if round == 2 && ordinal == 0 {
                                        64
                                    } else {
                                        1150
                                    }
                                })
                                .collect();
                            loop {
                                let mut turn = app.turn(bound).expect("datagram input turn");
                                if let Some((mut endpoints, step)) = turn.step() {
                                    endpoints.client.enable_gso().expect("native GSO");
                                    {
                                        let mut events = endpoints.client.view();
                                        let events = events.as_mut().get_mut();
                                        events.accepted.clear();
                                        events.settled.clear();
                                    }
                                    endpoints.server.view().get_mut().datagrams.clear();
                                    for (ordinal, (&handle, &len)) in
                                        handles.iter().zip(&lengths).enumerate()
                                    {
                                        endpoints.client.with_conn(
                                            step.now(),
                                            handle,
                                            |connection| {
                                                let mut conn =
                                                    connection.expect("sending connection");
                                                assert_eq!(conn.view().tx_queued(), 0);
                                                conn.try_datagram(vec![0xa0 + ordinal as u8; len])
                                                    .expect("original datagram admission");
                                                assert_eq!(conn.view().tx_queued(), 1);
                                            },
                                        );
                                    }
                                    let _ = turn.finish().expect("finish datagram input");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("datagram input wait");
                            }
                            let expected = handles.len();
                            loop {
                                let mut turn = app.turn(bound).expect("datagram completion turn");
                                let done = if let Some((mut endpoints, _)) = turn.step() {
                                    let ready = endpoints.server.handler().datagrams.len()
                                        == expected
                                        && endpoints.client.handler().settled.len()
                                            == endpoints.client.handler().accepted.len()
                                        && handles.iter().all(|handle| {
                                            let (_, _, conn) = endpoints
                                                .client
                                                .inspect(*handle)
                                                .expect("retained sending connection");
                                            conn.tx_queued() == 0
                                                && conn.unacked(Epoch::Application) == 0
                                        });
                                    if ready {
                                        let client = endpoints.client.handler();
                                        let server = endpoints.server.handler();
                                        assert_eq!(client.certificates, 0);
                                        assert_eq!(server.certificates, 0);
                                        assert!(client.received.is_none(), "{:?}", client.received);
                                        assert!(
                                            client.receive_error.is_none(),
                                            "{:?}",
                                            client.receive_error
                                        );
                                        assert!(client.rejected.is_none(), "{:?}", client.rejected);
                                        assert!(client.failed.is_none());
                                        assert!(server.received.is_none(), "{:?}", server.received);
                                        assert!(
                                            server.receive_error.is_none(),
                                            "{:?}",
                                            server.receive_error
                                        );
                                        assert!(server.rejected.is_none(), "{:?}", server.rejected);
                                        assert!(server.failed.is_none());
                                        for &(address, _, _) in &client.accepted {
                                            assert_eq!(address, remote);
                                        }
                                        assert!(client.transmitted.is_empty());
                                        let client = endpoints.client.handler();
                                        let segmented = connections == 4 && !varied && round < 2;
                                        if segmented {
                                            assert_eq!(client.accepted.len(), 1);
                                            let (_, bytes, shape) = &client.accepted[0];
                                            let Shape::Segmented {
                                                segment_size,
                                                datagrams,
                                            } = shape
                                            else {
                                                panic!(
                                                    "four admitted datagrams share a native flight"
                                                );
                                            };
                                            assert_eq!(datagrams.get(), 4);
                                            assert_eq!(*bytes, 4 * usize::from(segment_size.get()));
                                            if connections == 4 && round == 1 {
                                                assert_eq!(segment_size.get(), 29);
                                            }
                                        } else {
                                            assert_eq!(client.accepted.len(), expected);
                                            assert!(client.accepted.iter().all(
                                                |(_, _, shape)| matches!(shape, Shape::Plain)
                                            ));
                                        }
                                        if connections == 4 && !varied && round == 2 {
                                            assert!(
                                                client.accepted[0].1 < client.accepted[1].1,
                                                "unmatched queued front keeps its scalar turn"
                                            );
                                        }
                                        let current: Vec<_> = client
                                            .settled
                                            .iter()
                                            .map(|&(address, ptr, len)| {
                                                assert_eq!(address, remote);
                                                assert!(len != 0);
                                                ptr
                                            })
                                            .collect();
                                        if connections == 4 && !varied && round == 1 {
                                            assert_eq!(
                                                current, previous,
                                                "native CQ returns the original allocation"
                                            );
                                        }
                                        previous = current;
                                        let mut seen = endpoints.server.view();
                                        let seen = &mut seen.as_mut().get_mut().datagrams;
                                        for (ordinal, len) in lengths.iter().copied().enumerate() {
                                            let found = seen
                                                .iter()
                                                .position(|(_, data)| {
                                                    data.len() == len
                                                        && data.iter().all(|value| {
                                                            *value == 0xa0 + ordinal as u8
                                                        })
                                                })
                                                .expect("every original payload authenticates");
                                            seen.swap_remove(found);
                                        }
                                        assert!(seen.is_empty());
                                    }
                                    ready
                                } else {
                                    false
                                };
                                if done {
                                    let _ = turn.finish().expect("finish native observations");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("datagram completion wait");
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("session retirement")
                    .expect("native application");
                    assert!(
                        server_events.received.is_none(),
                        "{:?}",
                        server_events.received
                    );
                    assert!(
                        server_events.receive_error.is_none(),
                        "{:?}",
                        server_events.receive_error
                    );
                    assert!(
                        server_events.rejected.is_none(),
                        "{:?}",
                        server_events.rejected
                    );
                    assert!(
                        server_events.transmitted.is_empty(),
                        "{:?}",
                        server_events.transmitted
                    );
                    assert!(server_events.failed.is_none());
                    assert!(
                        client_events.received.is_none(),
                        "{:?}",
                        client_events.received
                    );
                    assert!(
                        client_events.receive_error.is_none(),
                        "{:?}",
                        client_events.receive_error
                    );
                    assert!(
                        client_events.rejected.is_none(),
                        "{:?}",
                        client_events.rejected
                    );
                    assert!(
                        client_events.transmitted.is_empty(),
                        "{:?}",
                        client_events.transmitted
                    );
                    assert!(client_events.failed.is_none());
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("native retirement");
    }
}
