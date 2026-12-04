use crate::common::{
    peer,
    receive::client::{DatagramApp, Pull, Server, is_datagram_idle},
    recovery,
    retry::{BIND, ENDPOINT, Events, traces::Immediate},
    suite::peers::tls,
};
use dope::core::executor::Build as _;
use dope::{
    core::{
        driver::route::Id,
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::runtime::mux::router::Set;
use dope_quic::{
    client::{self, EndpointSpec, build},
    conn::life::options::Options,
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
fn retains_datagram_sources() {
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
    let settings = Events::settings(16, (serve.as_ref(), dial.as_ref())).expect("driver claims");
    let retry = Immediate::default();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut received = Vec::<(client::AttemptId, Vec<u8>)>::new();
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let mut srv_obs = Server::default();
            let mut protocol = Pull::<usize>::default();

            let (server, client, bound) = {
                let driver = core.driver();
                let bound: Bound<Span> = Duration::from_secs(2).into();
                let server = serve.bind(&mut srv_obs, driver).expect("server");
                let address = server.local_addr();
                let auth = tls::client(public).expect("client TLS");
                let ends = (0..3)
                    .map(|_| EndpointSpec {
                        addr: address,
                        authority: auth.try_clone().expect("authority reference"),
                    })
                    .collect();
                let client = build::Builder::flat(
                    ends,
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
            let outcome =
                session::Session::run_for(core, DatagramApp { server, client }, TIMEOUT, |app| {
                    let handles = loop {
                        let mut turn = app.turn(bound)?;
                        let handles = if let Some((mut ends, step)) = turn.step() {
                            if ends.client.protocol().connected == 0b111
                                && ends.server.handler().connected.len() == 3
                            {
                                assert!(
                                    ends.client
                                        .datagram(step.now())
                                        .expect("empty pull")
                                        .is_none()
                                );
                                let handles = ends.server.handler().connected.clone();
                                for (source, handle) in handles.iter().copied().enumerate() {
                                    ends.server.connections(step.now()).run(handle, |conn| {
                                        let (_, mut conn) = conn.expect("server connection");
                                        for sequence in 0..2 {
                                            conn.packets().try_datagram(vec![source as u8, sequence])
                                                .expect("datagram admission");
                                        }
                                        let stream = conn.sender().open_bidi().expect("stream admission");
                                        conn.sender().send(stream.send(), b"stream").expect("stream send");
                                    });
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
                        let recv = if let Some((mut ends, step)) = turn.step() {
                            ends.client.protocol().streams == 3
                                && handles.iter().all(|handle| {
                                    ends.server.connections(step.now()).run(*handle, |conn| {
                                        let (_, conn) = conn.expect("retained server connection");
                                        is_datagram_idle(conn.view().output())
                                    })
                                })
                        } else {
                            false
                        };
                        if recv {
                            let _ = turn.finish()?;
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))?;
                    }
                    let mut closed = None;
                    loop {
                        let mut turn = app.turn(bound)?;
                        let finished = if let Some((mut ends, step)) = turn.step() {
                            let client = &mut ends.client;
                            let (attempt, data) = client
                                .datagram(step.now())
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
                                assert_eq!(
                                    received
                                        .iter()
                                        .rfind(|(seen, _)| *seen == attempt)
                                        .map(|(_, bytes)| bytes.as_slice()),
                                    Some([data[0], 0].as_slice()),
                                    "each surviving source supplies its second datagram once"
                                );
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
                                Set::new(state, now.into_raw()).run(handle, |conn| {
                                    conn.expect("selected source")
                                        .1
                                        .close(errors::Code::ZERO, Vec::new());
                                });
                                let result = match life.resolve(state.domain().identity(), attempt)
                                {
                                    Ok(handle) => {
                                        Set::new(state, now.into_raw()).run(handle, |conn| {
                                            let _ = conn?;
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
                                        .datagram(step.now())
                                        .expect("drained ready queue")
                                        .is_none()
                                );
                                client.close_all(step.now());
                                assert!(
                                    client
                                        .datagram(step.now())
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
                    app.run(TIMEOUT).map(|_| ())
                });
            assert!(srv_obs.error.is_none(), "{:?}", srv_obs.error);
            assert!(protocol.error.is_none(), "{:?}", protocol.error);
            assert!(protocol.terminal.is_none(), "unexpected stream event");
            assert_eq!(protocol.closed, protocol.connected.count_ones());
            outcome
                .expect("session completion")
                .expect("application completion");
        },
        |native| native.expect("driver retirement"),
    );
    assert_eq!(received.len(), 5);
    assert!(retry.0.get().is_none());
    teardown.verify().expect("receive retirement");
}
