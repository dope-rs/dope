pub mod common;

use o3::buffer::resident;
use common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events as DriverEvents},
    runtime::reap::{Events, Pair},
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
use o3::buffer::storage;
use std::time::Duration;

#[test]
fn native_reap_releases_once_before_close_and_reuses_only_retired_generations() {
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
        let authority = tls::client(public).expect("client authority");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(
            source,
            DriverEvents::settings(16, (serve.as_ref(), dial.as_ref())).expect("native claims"),
        );
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        let mut native = domain::Teardown::default();
        generation
            .run(
                &mut native,
                (),
                (),
                |(), _, core| {
                    let (server, client, bound) = {
                        let driver = core.driver();
                        let bound: Bound<Span> = Duration::from_secs(5).into();
                        let server = serve
                            .bind(Events::default(), driver)
                            .expect("server endpoint");
                        let client = dial
                            .bind(Events::default(), driver)
                            .expect("client endpoint");
                        (server, client, bound)
                    };
                    let remote = server.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, Pair { server, client }, TIMEOUT, |app| {
                        let handle = loop {
                            let mut turn = app.turn(bound).expect("connect turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                let handle = endpoints
                                    .client
                                    .connect(
                                        step.now(),
                                        remote,
                                        &authority,
                                        params.clone(),
                                        vec![0x42; 8],
                                    )
                                    .expect("native connection");
                                let _ = turn.finish().expect("finish connect");
                                break handle;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("connect wait");
                        };
                        let (peer_handle, mut idle_deadline) = loop {
                            let mut turn = app.turn(bound).expect("handshake turn");
                            let ready = if let Some((mut endpoints, step)) = turn.step() {
                                if endpoints.client.handler().established.as_slice() == [handle]
                                    && endpoints.server.handler().established.len() == 1
                                {
                                    let peer_handle = endpoints.server.handler().established[0];
                                    let settled = endpoints.client.with_conn(
                                        step.now(),
                                        handle,
                                        |connection| {
                                            let conn = connection.expect("client connection");
                                            conn.view().is_ready()
                                                && [
                                                    Epoch::Initial,
                                                    Epoch::Handshake,
                                                    Epoch::Application,
                                                ]
                                                .into_iter()
                                                .all(|epoch| conn.view().unacked(epoch) == 0)
                                        },
                                    );
                                    let deadline = endpoints.server.with_conn(
                                        step.now(),
                                        peer_handle,
                                        |connection| {
                                            let conn = connection.expect("server connection");
                                            if [
                                                Epoch::Initial,
                                                Epoch::Handshake,
                                                Epoch::Application,
                                            ]
                                            .into_iter()
                                            .all(|epoch| conn.view().unacked(epoch) == 0)
                                            {
                                                conn.view().next_timer()
                                            } else {
                                                None
                                            }
                                        },
                                    );
                                    deadline
                                        .filter(|at| settled && *at > step.now().into_raw())
                                        .map(|at| (peer_handle, at))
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
                                if let Some((mut endpoints, step)) = turn.step() {
                                    assert!(step.now().into_raw() < idle_deadline);
                                    endpoints
                                        .client
                                        .with_conn(step.now(), handle, |connection| {
                                            connection
                                                .expect("active client")
                                                .try_datagram(b"keepalive".to_vec())
                                                .expect("keepalive admission");
                                        });
                                    let _ = turn.finish().expect("finish keepalive input");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(1))
                                    .expect("keepalive input wait");
                            }
                            loop {
                                let mut turn =
                                    app.turn(bound).expect("authenticated keepalive turn");
                                let extended = if let Some((mut endpoints, step)) = turn.step() {
                                    if endpoints.server.handler().datagrams.len() == 1 {
                                        assert_eq!(
                                            endpoints.server.handler().datagrams[0].0,
                                            peer_handle
                                        );
                                        assert_eq!(
                                            endpoints.server.handler().datagrams[0].1,
                                            b"keepalive"
                                        );
                                        assert!(endpoints.server.handler().closed.is_empty());
                                        endpoints.server.with_conn(
                                            step.now(),
                                            peer_handle,
                                            |connection| {
                                                let conn = connection.expect("active server");
                                                conn.view()
                                                    .next_timer()
                                                    .filter(|at| *at > idle_deadline)
                                            },
                                        )
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                };
                                if let Some(deadline) = extended {
                                    idle_deadline = deadline;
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
                                if let Some((mut endpoints, step)) = turn.step() {
                                    let stream = endpoints.client.with_conn(
                                        step.now(),
                                        handle,
                                        |connection| {
                                            let mut conn = connection.expect("retained sender");
                                            let stream =
                                                conn.open_bidi().expect("stream admission");
                                            let bytes = storage::Shared::try_copy(b"retained")
                                                .expect("retained owner");
                                            assert!(matches!(
                                                conn.try_send(
                                                    stream.send(),
                                                    send::Buffer::Retained(
                                                        storage::Shared::<resident::State<'_>>::from(bytes)
                                                            .into()
                                                    ),
                                                ),
                                                SendOutcome::Accepted
                                            ));
                                            conn.close(errors::Code::ZERO, Vec::new());
                                            assert_eq!(
                                                conn.try_datagram(b"stale".to_vec()),
                                                Err(errors::SendFailure::Closed(b"stale".to_vec()))
                                            );
                                            stream.id()
                                        },
                                    );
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
                            let schedule = if let Some((mut endpoints, step)) = turn.step() {
                                let client = endpoints.client.handler();
                                let server = endpoints.server.handler();
                                if client.closed.as_slice() == [handle]
                                    && server.closed.as_slice() == [peer_handle]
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
                                        if endpoints.client.len() == 1
                                            && endpoints.server.len() == 1
                                        {
                                            assert!(matches!(
                                                endpoints.client.with_conn(
                                                    step.now(),
                                                    handle,
                                                    |connection| connection.err()
                                                ),
                                                Some(errors::Access::Closed)
                                            ));
                                            assert_eq!(
                                                endpoints.client.try_close(step.now(), handle),
                                                Err(errors::Access::Closed)
                                            );
                                            match (
                                                endpoints.client.deadline(step.now()),
                                                endpoints.server.deadline(step.now()),
                                            ) {
                                                (Some(client), Some(server))
                                                    if client > step.now().into_raw()
                                                        && server > step.now().into_raw() =>
                                                {
                                                    Some((client, server))
                                                }
                                                _ => None,
                                            }
                                        } else if endpoints.client.len() == 0
                                            && endpoints.server.len() == 0
                                        {
                                            Some((step.now().into_raw(), step.now().into_raw()))
                                        } else {
                                            None
                                        }
                                    } else {
                                        assert!(client.released.is_empty());
                                        assert!(server.released.is_empty());
                                        assert!(step.now().into_raw() >= idle_deadline);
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
                            let retired = if let Some((mut endpoints, step)) = turn.step() {
                                let now = step.now();
                                assert_eq!(endpoints.client.handler().closed.as_slice(), [handle]);
                                assert_eq!(
                                    endpoints.server.handler().closed.as_slice(),
                                    [peer_handle]
                                );
                                assert_eq!(
                                    endpoints.client.handler().released.len(),
                                    usize::from(retained.is_some())
                                );
                                assert!(endpoints.server.handler().released.is_empty());
                                if retained.is_some() {
                                    if now.into_raw() < schedule.0 {
                                        assert_eq!(
                                            endpoints.client.len(),
                                            1,
                                            "closing generation retains its row"
                                        );
                                    }
                                    if now.into_raw() < schedule.1 {
                                        assert_eq!(
                                            endpoints.server.len(),
                                            1,
                                            "draining generation retains its row"
                                        );
                                    }
                                }
                                endpoints.client.len() == 0 && endpoints.server.len() == 0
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
                            if let Some((mut endpoints, step)) = turn.step() {
                                assert!(matches!(
                                    endpoints
                                        .client
                                        .with_conn(step.now(), handle, |connection| connection
                                            .err()),
                                    Some(errors::Access::InvalidHandle)
                                ));
                                assert_eq!(
                                    endpoints.client.try_close(step.now(), handle),
                                    Err(errors::Access::InvalidHandle)
                                );
                                let replacement = endpoints
                                    .client
                                    .connect(
                                        step.now(),
                                        remote,
                                        &authority,
                                        params.clone(),
                                        vec![0x99, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42],
                                    )
                                    .expect("recycled connection row");
                                assert_ne!(replacement, handle);
                                assert_eq!(endpoints.client.len(), 1);
                                endpoints
                                    .client
                                    .with_conn(step.now(), replacement, |connection| {
                                        let _ = connection.expect("current generation");
                                    });
                                assert_eq!(endpoints.client.handler().closed.as_slice(), [handle]);
                                assert_eq!(
                                    endpoints.client.handler().released.len(),
                                    usize::from(retained.is_some())
                                );
                                let _ = turn.finish().expect("finish generation reuse");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("generation reuse wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("session retirement")
                    .expect("native application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("native retirement");
    }
}
