use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, wait_for};
use crate::common::{
    peer, recovery,
    retry::{self, BIND, ENDPOINT},
    runtime::gso::{self, Events, Pair},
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
    conn::Epoch,
    runtime::{
        endpoint::{client, config::Config, server},
        mux::handler::Shape,
        receive,
    },
};
use dope_test::harness::Executor;
use dope_test::harness::scenario::TIMEOUT;
use std::time::Duration;

#[test]
fn groups_keep_storage() {
    for (conns, varied) in [(3usize, false), (4, true), (4, false)] {
        let (signing, public) = peer::raw(0x47).expect("identity");
        let options = gso::try_options().expect("GSO options");
        let params = options.params().clone();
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
        let settings = retry::Events::settings(32, (serve.as_ref(), dial.as_ref()))
            .expect("actual native claims");
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        Executor(source, settings).run(&mut teardown, |core| {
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
                    let handles = once(app, bound, WAIT, |Step(mut peers, step)| {
                        (0..conns)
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
                            .collect::<Vec<_>>()
}).expect("connection");
                    wait_for(app, bound, WAIT, |Step(peers, _)| {
                            peers.client.handler().established.len() == conns
                                && peers.server.handler().established.len() == conns
                                && handles.iter().all(|handle| {
                                    let (_, _, conn) =
                                        peers.client.inspect(*handle).expect("established client");
                                    conn.output().lifecycle.state.is_ready()
                                        && [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                                            .into_iter()
                                            .all(|epoch| {
                                                conn.output().recovery.packet_journals.count(epoch)
                                                    == 0
                                            })
                                })
                                && peers.server.handler().established.iter().copied().all(
                                    |handle| {
                                        let (_, _, conn) = peers
                                            .server
                                            .inspect(handle)
                                            .expect("established server");
                                        [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                                            .into_iter()
                                            .all(|epoch| {
                                                conn.output().recovery.packet_journals.count(epoch)
                                                    == 0
                                            })
                                    },
                                )
                                && peers.client.handler().settled.len()
                                    == peers.client.handler().accepted.len()
                                && peers.server.handler().settled.len()
                                    == peers.server.handler().accepted.len()
                        }).expect("handshake turn");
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
                        once(app, bound, WAIT, |Step(mut peers, step)| {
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
                                assert_live(peers.client.connections(step.now()), handle, |mut conn| {
                                    assert_eq!(conn.view().output().datagrams.len(), 0);
                                    conn.packets().try_datagram(vec![0xa0 + ordinal as u8; len])
                                        .expect("original datagram admission");
                                    assert_eq!(conn.view().output().datagrams.len(), 1);
                                });
                            }
}).expect("datagram input");
                        let expected = handles.len();
                        wait_for(app, bound, WAIT, |Step(mut peers, _)| {
                                let ready = peers.server.handler().datagrams.len() == expected
                                    && peers.client.handler().settled.len()
                                        == peers.client.handler().accepted.len()
                                    && handles.iter().all(|handle| {
                                        let (_, _, conn) = peers
                                            .client
                                            .inspect(*handle)
                                            .expect("retained sending connection");
                                        let out = conn.output();
                                        out.datagrams.is_empty()
                                            && out.recovery.packet_journals.count(Epoch::Application) == 0
                                    });
                                if ready {
                                    let client = peers.client.handler();
                                    assert!(client.accepted.iter().all(|(address, _, _)| *address == remote));
                                    let gso = conns == 4 && !varied && round < 2;
                                    if gso {
                                        assert_eq!(client.accepted.len(), 1);
                                        let (_, bytes, shape) = client.accepted[0];
                                        assert!(matches!(shape, Shape::Segmented { segment_size, datagrams }
                                            if datagrams.get() == 4 && bytes == 4 * usize::from(segment_size.get())
                                            && (round != 1 || segment_size.get() == 29)));
                                    } else {
                                        assert_eq!(client.accepted.len(), expected);
                                        assert!(
                                            client
                                                .accepted
                                                .iter()
                                                .all(|(_, _, shape)| matches!(shape, Shape::Plain))
                                        );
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
                                                    && data
                                                        .iter()
                                                        .all(|value| *value == 0xa0 + ordinal as u8)
                                            })
                                            .expect("every original payload authenticates");
                                        seen.swap_remove(found);
                                    }
                                    assert!(seen.is_empty());
                                }
                                ready
                            }).expect("datagram completion turn")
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
        }, |native| native.expect("driver retirement"));
        teardown.verify().expect("native retirement");
    }
}
