use crate::common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::reap::{self, Pair},
    suite::peers::tls,
};
use dope::core::executor::Build as _;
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
    conn::{Epoch, life::options::Options, stream::SendOutcome},
    errors,
    proto::param,
    runtime::{
        endpoint::{client, config::Config, server},
        receive,
    },
    stream::{release::Cause, send},
};
use dope_test::harness::scenario::TIMEOUT;
use o3::buffer::resident;
use o3::buffer::storage;
use std::time::Duration;

#[test]
fn reap_precedes_reuse() {
    for idle_ms in [50u64, 100, 30_000] {
        let (signing, public) = peer::raw(0x39).expect("identity");
        let params = param::Set::builder()
            .idle_ms(idle_ms)
            .udp_max(1200)
            .datagram(Some(65_535))
            .initial_data(1024)
            .local_bidi(1024)
            .remote_bidi(1024)
            .bidi_count(1)
            .try_build()
            .expect("transport parameters");
        let limits = Config {
            packet_buffer_bytes: 1200,
            ..ENDPOINT
        };
        let serve = server::Plan::<0, receive::Copied>::new(
            BIND,
            signing.server().expect("server TLS"),
            Options::try_from(params.clone()).expect("server options"),
            limits,
        )
        .expect("server plan");
        let dial = client::Plan::<1>::new(BIND, limits).expect("client plan");
        let auth = tls::client(public).expect("client authority");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let settings =
            Events::settings(16, (serve.as_ref(), dial.as_ref())).expect("native claims");
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        let failures = source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let mut srv_log = reap::Events::default();
                let mut cli_log = reap::Events::default();
                let (server, client, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_secs(5).into();
                    let server = serve.bind(&mut srv_log, driver).expect("server endpoint");
                    let client = dial.bind(&mut cli_log, driver).expect("client endpoint");
                    (server, client, bound)
                };
                let remote = server.local_addr();
                Session::run_for(core, Pair { server, client }, TIMEOUT, |app| {
                    let handle = loop {
                        let mut turn = app.turn(bound).expect("connect turn");
                        if let Some((mut peers, step)) = turn.step() {
                            let handle = peers
                                .client
                                .connect(step.now(), remote, &auth, params.clone(), vec![0x42; 8])
                                .expect("native connection");
                            let _ = turn.finish().expect("finish connect");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("connect wait");
                    };
                    let (peer_id, mut idle_at) = loop {
                        let mut turn = app.turn(bound).expect("handshake turn");
                        let ready = if let Some((mut peers, step)) = turn.step() {
                            if peers.client.handler().established.as_slice() == [handle]
                                && peers.server.handler().established.len() == 1
                            {
                                let peer_id = peers.server.handler().established[0];
                                let settled =
                                    peers.client.connections(step.now()).run(handle, |access| {
                                        let (_, conn) = access.expect("client connection");
                                        conn.view().output().lifecycle.state.is_ready()
                                            && [
                                                Epoch::Initial,
                                                Epoch::Handshake,
                                                Epoch::Application,
                                            ]
                                            .into_iter()
                                            .all(
                                                |epoch| {
                                                    conn.view()
                                                        .output()
                                                        .recovery
                                                        .packet_journals
                                                        .count(epoch)
                                                        == 0
                                                },
                                            )
                                    });
                                let deadline =
                                    peers.server.connections(step.now()).run(peer_id, |access| {
                                        let (_, conn) = access.expect("server connection");
                                        if [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                                            .into_iter()
                                            .all(|epoch| {
                                                conn.view()
                                                    .output()
                                                    .recovery
                                                    .packet_journals
                                                    .count(epoch)
                                                    == 0
                                            })
                                        {
                                            conn.view().next_timer()
                                        } else {
                                            None
                                        }
                                    });
                                deadline
                                    .filter(|at| settled && *at > step.now().into_raw())
                                    .map(|at| (peer_id, at))
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        if let Some(ready) = ready {
                            let _ = turn.finish().expect("finish handshake");
                            break ready;
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("handshake wait");
                    };
                    if idle_ms == 100 {
                        loop {
                            let mut turn = app.turn(bound).expect("keepalive input turn");
                            if let Some((mut peers, step)) = turn.step() {
                                assert!(step.now().into_raw() < idle_at);
                                peers.client.connections(step.now()).run(handle, |access| {
                                    access
                                        .expect("active client")
                                        .1
                                        .packets().try_datagram(b"keepalive".to_vec())
                                        .expect("keepalive admission");
                                });
                                let _ = turn.finish().expect("finish keepalive input");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("keepalive input wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("authenticated keepalive turn");
                            let extended = if let Some((mut peers, step)) = turn.step() {
                                if peers.server.handler().datagrams.len() == 1 {
                                    assert_eq!(peers.server.handler().datagrams[0].0, peer_id);
                                    assert_eq!(peers.server.handler().datagrams[0].1, b"keepalive");
                                    assert!(peers.server.handler().closed.is_empty());
                                    peers.server.connections(step.now()).run(peer_id, |access| {
                                        let (_, conn) = access.expect("active server");
                                        conn.view().next_timer().filter(|at| *at > idle_at)
                                    })
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            if let Some(deadline) = extended {
                                idle_at = deadline;
                                let _ = turn.finish().expect("finish keepalive observation");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("keepalive receive wait");
                        }
                    }
                    let retained = if idle_ms == 30_000 {
                        loop {
                            let mut turn = app.turn(bound).expect("retained close input turn");
                            if let Some((mut peers, step)) = turn.step() {
                                let stream =
                                    peers.client.connections(step.now()).run(handle, |access| {
                                        let (_, mut conn) = access.expect("retained sender");
                                        let stream = conn.sender().open_bidi().expect("stream admission");
                                        let bytes = storage::Shared::try_copy(b"retained")
                                            .expect("retained owner");
                                        assert!(matches!(
                                            conn.sender().try_send(
                                                stream.send(),
                                                send::Buffer::Retained(
                                                    storage::NonEmpty::try_new(storage::Shared::<
                                                        resident::State<'_>,
                                                    >::from(
                                                        bytes
                                                    ),)
                                                    .map_err(o3::mem::Rejected::discard)
                                                    .expect("nonempty retained owner")
                                                    .into()
                                                ),
                                            ),
                                            SendOutcome::Accepted
                                        ));
                                        conn.close(errors::Code::ZERO, Vec::new());
                                        assert_eq!(
                                            conn.packets().try_datagram(b"stale".to_vec()),
                                            Err(errors::SendFailure::Closed(b"stale".to_vec()))
                                        );
                                        stream.id()
                                    });
                                let _ = turn.finish().expect("finish retained close");
                                break Some(stream);
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("retained close wait");
                        }
                    } else {
                        None
                    };
                    let schedule = loop {
                        let mut turn = app.turn(bound).expect("close observation turn");
                        let schedule = if let Some((mut peers, step)) = turn.step() {
                            let client = peers.client.handler();
                            let server = peers.server.handler();
                            if client.closed.as_slice() == [handle]
                                && server.closed.as_slice() == [peer_id]
                            {
                                if let Some(stream) = retained {
                                    assert_eq!(client.released.len(), 1);
                                    let (owner, (source, charge, cause)) = &client.released[0];
                                    assert_eq!(*owner, handle);
                                    assert_eq!(source.id(), stream);
                                    assert!(matches!(cause, Cause::Closed));
                                    assert_eq!(charge.logical_bytes, b"retained".len());
                                    assert_eq!(charge.owners, 1);
                                    assert!(server.released.is_empty());
                                    if peers.client.len() == 1 && peers.server.len() == 1 {
                                        assert!(matches!(
                                            peers
                                                .client
                                                .connections(step.now())
                                                .run(handle, |access| access.err()),
                                            Some(errors::Access::Closed)
                                        ));
                                        assert_eq!(
                                            peers.client.connections(step.now()).try_close(handle),
                                            Err(errors::Access::Closed)
                                        );
                                        match (
                                            peers.client.deadline(step.now()),
                                            peers.server.deadline(step.now()),
                                        ) {
                                            (Some(client), Some(server))
                                                if client > step.now().into_raw()
                                                    && server > step.now().into_raw() =>
                                            {
                                                Some((client, server))
                                            }
                                            _ => None,
                                        }
                                    } else if peers.client.len() == 0 && peers.server.len() == 0 {
                                        Some((step.now().into_raw(), step.now().into_raw()))
                                    } else {
                                        None
                                    }
                                } else {
                                    assert!(client.released.is_empty());
                                    assert!(server.released.is_empty());
                                    assert!(step.now().into_raw() >= idle_at);
                                    Some((step.now().into_raw(), step.now().into_raw()))
                                }
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        if let Some(schedule) = schedule {
                            let _ = turn.finish().expect("finish close observations");
                            break schedule;
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("close wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("retirement turn");
                        let retired = if let Some((peers, step)) = turn.step() {
                            let now = step.now();
                            assert_eq!(peers.client.handler().closed.as_slice(), [handle]);
                            assert_eq!(peers.server.handler().closed.as_slice(), [peer_id]);
                            assert_eq!(
                                peers.client.handler().released.len(),
                                usize::from(retained.is_some())
                            );
                            assert!(peers.server.handler().released.is_empty());
                            if retained.is_some() {
                                if now.into_raw() < schedule.0 {
                                    assert_eq!(
                                        peers.client.len(),
                                        1,
                                        "closing generation retains its row"
                                    );
                                }
                                if now.into_raw() < schedule.1 {
                                    assert_eq!(
                                        peers.server.len(),
                                        1,
                                        "draining generation retains its row"
                                    );
                                }
                            }
                            peers.client.len() == 0 && peers.server.len() == 0
                        } else {
                            false
                        };
                        if retired {
                            let _ = turn.finish().expect("finish native retirement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("retirement wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("generation reuse turn");
                        if let Some((mut peers, step)) = turn.step() {
                            assert!(matches!(
                                peers
                                    .client
                                    .connections(step.now())
                                    .run(handle, |access| access.err()),
                                Some(errors::Access::InvalidHandle)
                            ));
                            assert_eq!(
                                peers.client.connections(step.now()).try_close(handle),
                                Err(errors::Access::InvalidHandle)
                            );
                            let fresh = peers
                                .client
                                .connect(
                                    step.now(),
                                    remote,
                                    &auth,
                                    params.clone(),
                                    vec![0x99, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42],
                                )
                                .expect("recycled connection row");
                            assert_ne!(fresh, handle);
                            assert_eq!(peers.client.len(), 1);
                            peers.client.connections(step.now()).run(fresh, |access| {
                                let (_, _) = access.expect("current generation");
                            });
                            assert_eq!(peers.client.handler().closed.as_slice(), [handle]);
                            assert_eq!(
                                peers.client.handler().released.len(),
                                usize::from(retained.is_some())
                            );
                            let _ = turn.finish().expect("finish generation reuse");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(1))
                            .expect("generation reuse wait");
                    }
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("session retirement")
                .expect("native application");
                (srv_log.failure, cli_log.failure)
            },
            |native| native.expect("driver retirement"),
        );
        teardown.verify().expect("native retirement");
        assert!(failures.0.is_none(), "{:?}", failures.0);
        assert!(failures.1.is_none(), "{:?}", failures.1);
    }
}
