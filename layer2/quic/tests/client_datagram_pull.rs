pub mod common;

use common::{
    peer,
    receive::client::{DatagramApp, DatagramPull, Server},
    recovery,
    retry::{BIND, ENDPOINT, Events, traces::Immediate},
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
    client::{self, EndpointSpec, build},
    conn::{Epoch, life::options::Options},
    errors,
    proto::param,
    runtime::{
        endpoint::{client::Plan, config::Config, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use std::time::Duration;

#[test]
fn retains_datagrams_until_pull_and_rotates_ready_sources() {
    let (signing, public) = peer::raw(0x75).expect("identity");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(1200))
        .initial_data(1024)
        .local_bidi(1024)
        .remote_bidi(1024)
        .bidi_count(1)
        .try_build()
        .expect("parameters");
    let limits = Config {
        max_conns: 3,
        ..ENDPOINT
    };
    let serve = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        Options::try_from(params.clone()).expect("server options"),
        limits,
    )
    .expect("server plan");
    let dial = Plan::<1>::new(BIND, limits).expect("client plan");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(
        source,
        Events::settings(16, (serve.as_ref(), dial.as_ref())).expect("driver claims"),
    );
    let retry = Immediate::default();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    let mut received = Vec::<(client::AttemptId, Vec<u8>)>::new();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let mut server_events = Server::default();
                let mut protocol = DatagramPull::default();

                let (server, client, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    let server = serve.bind(&mut server_events, driver).expect("server");
                    let address = server.local_addr();
                    let authority = tls::client(public).expect("client TLS");
                    let endpoints = (0..3)
                        .map(|_| EndpointSpec {
                            addr: address,
                            authority: authority.try_clone().expect("authority reference"),
                        })
                        .collect();
                    let client = build::Builder::owned(
                        endpoints,
                        Options::try_from(params).expect("client options"),
                        &mut protocol,
                        retry.clone(),
                        client::Config {
                            event_budget: 8,
                            retry_budget: 8,
                        },
                    )
                    .bind(dial, driver)
                    .expect("client");
                    (server, client, bound)
                };
                let mut completion = session::Completion::new();
                let outcome = core.with_quiesce(
                    &mut completion,
                    DatagramApp { server, client },
                    TIMEOUT,
                    |app| {
                        let handles = loop {
                            let mut turn = app.turn(bound)?;
                            let handles = if let Some((mut endpoints, step)) = turn.step() {
                                if endpoints.client.protocol().connected == 3
                                    && endpoints.server.handler().connected.len() == 3
                                {
                                    assert!(
                                        endpoints
                                            .client
                                            .recv_datagram(step.now())
                                            .expect("empty pull")
                                            .is_none()
                                    );
                                    let handles = endpoints.server.handler().connected.clone();
                                    for (source, handle) in handles.iter().copied().enumerate() {
                                        endpoints.server.with_conn(
                                            step.now(),
                                            handle,
                                            |connection| {
                                                let mut conn =
                                                    connection.expect("server connection");
                                                for sequence in 0..2 {
                                                    conn.try_datagram(vec![source as u8, sequence])
                                                        .expect("datagram admission");
                                                }
                                                let stream =
                                                    conn.open_bidi().expect("stream admission");
                                                conn.send(stream.send(), b"stream")
                                                    .expect("stream send");
                                            },
                                        );
                                    }
                                    Some(handles)
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            if let Some(handles) = handles {
                                let _ = turn.finish()?;
                                break handles;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        };
                        loop {
                            let mut turn = app.turn(bound)?;
                            let delivered = if let Some((mut endpoints, step)) = turn.step() {
                                endpoints.client.protocol().streams == 3
                                    && handles.iter().all(|handle| {
                                        endpoints.server.with_conn(
                                            step.now(),
                                            *handle,
                                            |connection| {
                                                let conn =
                                                    connection.expect("retained server connection");
                                                conn.view().tx_queued() == 0
                                                    && conn.view().unacked(Epoch::Application) == 0
                                            },
                                        )
                                    })
                            } else {
                                false
                            };
                            if delivered {
                                assert!(received.is_empty(), "no pull before consumer admission");
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        let mut closed = None;
                        loop {
                            let mut turn = app.turn(bound)?;
                            let finished = if let Some((mut endpoints, step)) = turn.step() {
                                let client = &mut endpoints.client;
                                let (attempt, data) = client
                                    .recv_datagram(step.now())
                                    .expect("live pull")
                                    .expect("retained native head");
                                assert_eq!(data.len(), 2);
                                assert_eq!(attempt.generation(), 1);
                                if received.len() < 3 {
                                    assert_eq!(data[1], 0);
                                    assert!(
                                        received
                                            .iter()
                                            .all(|(seen, bytes)| seen.slot() != attempt.slot()
                                                && bytes[0] != data[0]),
                                        "one head per source before its second packet"
                                    );
                                } else {
                                    assert_eq!(data[1], 1);
                                    assert_ne!(Some(attempt), closed);
                                    assert!(received.iter().any(|(seen, bytes)| *seen == attempt
                                        && bytes[0] == data[0]
                                        && bytes[1] == 0));
                                }
                                received.push((attempt, data));
                                if received.len() == 3 {
                                    let attempt = received[0].0;
                                    client.seal();
                                    let now = step.now();
                                    let (life, state) = client.connections();
                                    let handle = life
                                        .resolve(state.domain().identity(), attempt)
                                        .expect("live source");
                                    state.with_conn(handle, now.into_raw(), |connection| {
                                        connection
                                            .expect("selected source")
                                            .close(errors::Code::ZERO, Vec::new());
                                    });
                                    let result = match life
                                        .resolve(state.domain().identity(), attempt)
                                    {
                                        Ok(handle) => {
                                            state.with_conn(handle, now.into_raw(), |connection| {
                                                let _ = connection?;
                                                Ok(())
                                            })
                                        }
                                        Err(error) => Err(error),
                                    };
                                    assert_eq!(result, Err(errors::Access::Closed));
                                    closed = Some(attempt);
                                }
                                if received.len() == 5 {
                                    assert!(
                                        client
                                            .recv_datagram(step.now())
                                            .expect("drained ready queue")
                                            .is_none()
                                    );
                                    client.close_all(step.now());
                                    assert!(
                                        client
                                            .recv_datagram(step.now())
                                            .expect("closed ready queue")
                                            .is_none()
                                    );
                                    true
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            if finished {
                                stop.fire().expect("shutdown signal");
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        app.run_for(TIMEOUT).map(|_| ())
                    },
                );
                assert!(server_events.error.is_none(), "{:?}", server_events.error);
                assert!(protocol.error.is_none(), "{:?}", protocol.error);
                assert!(protocol.terminal.is_none(), "unexpected stream event");
                outcome
                    .expect("session completion")
                    .expect("application completion");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    assert_eq!(received.len(), 5);
    assert!(retry.0.get().is_none());
    teardown.verify().expect("receive retirement");
}
