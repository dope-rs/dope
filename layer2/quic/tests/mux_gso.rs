pub mod common;

use common::{
    peer, recovery,
    retry::{self, BIND, ENDPOINT},
    runtime::gso::{Events, Pair},
    suite::peers::tls,
};
use dope::{
    core::{
        driver::route::Id,
        executor::{
            drive::clock::{Bound, Span},
            session::Session,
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
fn groups_keep_storage() {
    for (conns, varied) in [(3usize, false), (4, true), (4, false)] {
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
            max_conns: conns,
            outgoing_bytes_capacity: if conns == 4 && !varied {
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
        let auth = tls::client(public).expect("client authority");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let executor = recovery::executor(
            source,
            retry::Events::settings(32, (serve.as_ref(), dial.as_ref()))
                .expect("actual native claims"),
        );
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        executor
            .run(
                (),
                (),
                |(), _, core| {
                    let mut srv_log = Events::default();
                    let mut cli_log = Events::default();
                    let (server, client, bound) = {
                        let driver = core.driver();
                        let bound: Bound<Span> = Duration::from_secs(5).into();
                        let server = serve.bind(&mut srv_log, driver).expect("server endpoint");
                        let client = dial.bind(&mut cli_log, driver).expect("client endpoint");
                        (server, client, bound)
                    };
                    let remote = server.local_addr();
                    Session::run_for(core, Pair { server, client }, TIMEOUT, |app| {
                        let handles = loop {
                            let mut turn = app.turn(bound).expect("connection turn");
                            if let Some((mut peers, step)) = turn.step() {
                                let handles = (0..conns)
                                    .map(|ordinal| {
                                        peers
                                            .client
                                            .connect(
                                                step.now(),
                                                remote,
                                                &auth,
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
                            let ready = if let Some((peers, _)) = turn.step() {
                                peers.client.handler().established.len() == conns
                                    && peers.server.handler().established.len() == conns
                                    && handles.iter().all(|handle| {
                                        let (_, _, conn) = peers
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
                                    && peers.server.handler().established.iter().copied().all(
                                        |handle| {
                                            let (_, _, conn) = peers
                                                .server
                                                .inspect(handle)
                                                .expect("established server");
                                            [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                                                .into_iter()
                                                .all(|epoch| conn.unacked(epoch) == 0)
                                        },
                                    )
                                    && peers.client.handler().settled.len()
                                        == peers.client.handler().accepted.len()
                                    && peers.server.handler().settled.len()
                                        == peers.server.handler().accepted.len()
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
                        let rounds = if conns == 4 && !varied { 3 } else { 1 };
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
                                if let Some((mut peers, step)) = turn.step() {
                                    peers.client.enable_gso().expect("native GSO");
                                    {
                                        let mut events = peers.client.view();
                                        let events = events.as_mut().get_mut();
                                        events.accepted.clear();
                                        events.settled.clear();
                                    }
                                    peers.server.view().get_mut().datagrams.clear();
                                    for (ordinal, (&handle, &len)) in
                                        handles.iter().zip(&lengths).enumerate()
                                    {
                                        peers.client.with_conn(step.now(), handle, |conn| {
                                            let mut conn = conn.expect("sending connection");
                                            assert_eq!(conn.view().tx_queued(), 0);
                                            conn.try_datagram(vec![0xa0 + ordinal as u8; len])
                                                .expect("original datagram admission");
                                            assert_eq!(conn.view().tx_queued(), 1);
                                        });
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
                                let done = if let Some((mut peers, _)) = turn.step() {
                                    let ready = peers.server.handler().datagrams.len() == expected
                                        && peers.client.handler().settled.len()
                                            == peers.client.handler().accepted.len()
                                        && handles.iter().all(|handle| {
                                            let (_, _, conn) = peers
                                                .client
                                                .inspect(*handle)
                                                .expect("retained sending connection");
                                            conn.tx_queued() == 0
                                                && conn.unacked(Epoch::Application) == 0
                                        });
                                    if ready {
                                        let client = peers.client.handler();
                                        let server = peers.server.handler();
                                        assert!(client.error.is_none(), "{:?}", client.error);
                                        assert!(server.error.is_none(), "{:?}", server.error);
                                        for &(address, _, _) in &client.accepted {
                                            assert_eq!(address, remote);
                                        }
                                        assert!(client.transmitted.is_empty());
                                        let client = peers.client.handler();
                                        let gso = conns == 4 && !varied && round < 2;
                                        if gso {
                                            assert_eq!(client.accepted.len(), 1);
                                            let (_, bytes, shape) = &client.accepted[0];
                                            let Shape::Segmented {
                                                segment_size: stride,
                                                datagrams: messages,
                                            } = shape
                                            else {
                                                panic!(
                                                    "four admitted datagrams share a native flight"
                                                );
                                            };
                                            assert_eq!(messages.get(), 4);
                                            assert_eq!(*bytes, 4 * usize::from(stride.get()));
                                            if conns == 4 && round == 1 {
                                                assert_eq!(stride.get(), 29);
                                            }
                                        } else {
                                            assert_eq!(client.accepted.len(), expected);
                                            assert!(client.accepted.iter().all(
                                                |(_, _, shape)| matches!(shape, Shape::Plain)
                                            ));
                                        }
                                        if conns == 4 && !varied && round == 2 {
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
                                        if conns == 4 && !varied && round == 1 {
                                            assert_eq!(
                                                current, previous,
                                                "native CQ returns the original allocation"
                                            );
                                        }
                                        previous = current;
                                        let mut seen = peers.server.view();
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
                        app.run(TIMEOUT).map(|_| ())
                    })
                    .expect("session retirement")
                    .expect("native application");
                    assert!(srv_log.error.is_none(), "{:?}", srv_log.error);
                    assert!(srv_log.transmitted.is_empty(), "{:?}", srv_log.transmitted);
                    assert!(cli_log.error.is_none(), "{:?}", cli_log.error);
                    assert!(cli_log.transmitted.is_empty(), "{:?}", cli_log.transmitted);
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("native retirement");
    }
}
