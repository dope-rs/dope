pub mod common;

use common::{
    peer,
    receive::client::{PREFIX, RESET, STOPPED, SUFFIX, Server, StreamApp, StreamPull},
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
    client::{self, EndpointSpec, build, protocol::Stream},
    conn::{Epoch, life::options::Options},
    proto::param,
    runtime::{
        endpoint::{client::Plan, config::Config, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use o3::buffer::Residency as _;
use std::time::Duration;

#[test]
fn mixed_pull_preserves_fragments_and_independent_readiness() {
    let (signing, public) = peer::raw(0x7e).expect("identity");
    let server = signing.server().expect("server TLS");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(1200))
        .initial_data(1024)
        .local_bidi(1024)
        .remote_bidi(1024)
        .bidi_count(2)
        .try_build()
        .expect("parameters");
    let first = server::Plan::<0, receive::Copied>::new(
        BIND,
        server.clone(),
        Options::try_from(params.clone()).expect("first options"),
        ENDPOINT,
    )
    .expect("first server plan");
    let second = server::Plan::<2, receive::Copied>::new(
        BIND,
        server,
        Options::try_from(params.clone()).expect("second options"),
        ENDPOINT,
    )
    .expect("second server plan");
    let plan = Plan::<1, receive::Adaptive>::new(
        BIND,
        Config {
            max_conns: 2,
            ..ENDPOINT
        },
    )
    .expect("client plan");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(
        source,
        Events::settings(16, ((first.as_ref(), second.as_ref()), plan.as_ref()))
            .expect("driver claims"),
    );
    let retry = Immediate::default();
    let mut teardown =
        recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<2>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let mut first_events = Server::default();
                let mut second_events = Server::default();
                let mut protocol = StreamPull::default();

                let (first, second, client, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_secs(2).into();
                    let first = first.bind(&mut first_events, driver).expect("first server");
                    let second = second
                        .bind(&mut second_events, driver)
                        .expect("second server");
                    let authority = tls::client(public).expect("client TLS");
                    let endpoints = [first.local_addr(), second.local_addr()]
                        .into_iter()
                        .map(|addr| EndpointSpec {
                            addr,
                            authority: authority.try_clone().expect("authority reference"),
                        })
                        .collect();
                    let client = build::Builder::owned(
                        endpoints,
                        Options::try_from(params).expect("client options"),
                        &mut protocol,
                        retry.clone(),
                        client::Config {
                            event_budget: 1,
                            retry_budget: 1,
                        },
                    )
                    .bind(plan, driver)
                    .expect("client endpoint");
                    (first, second, client, bound)
                };
                let mut completion = session::Completion::new();
                let outcome = core.with_quiesce(
                    &mut completion,
                    StreamApp {
                        first,
                        second,
                        client,
                    },
                    TIMEOUT,
                    |app| {
                        let (readable, datagram) = loop {
                            let mut turn = app.turn(bound)?;
                            let handles = if let Some((mut endpoints, step)) = turn.step() {
                                if endpoints.client.protocol().connected == 0 {
                                    assert!(
                                        endpoints
                                            .client
                                            .recv_stream(step.now())
                                            .expect("pending stream")
                                            .is_none()
                                    );
                                    assert!(
                                        endpoints
                                            .client
                                            .recv_datagram(step.now())
                                            .expect("pending datagram")
                                            .is_none()
                                    );
                                }
                                if endpoints.client.protocol().connected == 3
                                    && endpoints.first.handler().connected.len() == 1
                                    && endpoints.second.handler().connected.len() == 1
                                {
                                    for _ in 0..4 {
                                        match endpoints
                                            .client
                                            .recv_stream(step.now())
                                            .expect("initial stream credit")
                                        {
                                            Some((_, Stream::Writable)) => {}
                                            None => break,
                                            Some(_) => panic!("payload before admission"),
                                        }
                                    }
                                    assert!(
                                        endpoints
                                            .client
                                            .recv_stream(step.now())
                                            .expect("drained stream credit")
                                            .is_none()
                                    );
                                    assert!(
                                        endpoints
                                            .client
                                            .recv_datagram(step.now())
                                            .expect("initial datagram queue")
                                            .is_none()
                                    );
                                    let readable = endpoints.first.handler().connected[0];
                                    let datagram = endpoints.second.handler().connected[0];
                                    endpoints.second.with_conn(
                                        step.now(),
                                        datagram,
                                        |connection| {
                                            let mut conn = connection.expect("datagram connection");
                                            for data in [b"first".as_slice(), b"queued".as_slice()]
                                            {
                                                conn.try_datagram(data.to_vec())
                                                    .expect("datagram admission");
                                            }
                                        },
                                    );
                                    Some((readable, datagram))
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
                        let stream = loop {
                            let mut turn = app.turn(bound)?;
                            let stream = if let Some((mut endpoints, step)) = turn.step() {
                                let acknowledged = endpoints.second.with_conn(
                                    step.now(),
                                    datagram,
                                    |connection| {
                                        let conn = connection.expect("datagram source");
                                        conn.view().tx_queued() == 0
                                            && conn.view().unacked(Epoch::Application) == 0
                                    },
                                );
                                if acknowledged {
                                    Some(endpoints.first.with_conn(
                                        step.now(),
                                        readable,
                                        |connection| {
                                            let mut conn = connection.expect("stream source");
                                            let stream =
                                                conn.open_bidi().expect("stream admission");
                                            conn.send(stream.send(), PREFIX).expect("prefix send");
                                            stream.id()
                                        },
                                    ))
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            if let Some(stream) = stream {
                                let _ = turn.finish()?;
                                break stream;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        };
                        loop {
                            let mut turn = app.turn(bound)?;
                            let acknowledged = if let Some((mut endpoints, step)) = turn.step() {
                                endpoints
                                    .first
                                    .with_conn(step.now(), readable, |connection| {
                                        let mut conn = connection.expect("prefix source");
                                        let view = conn.view();
                                        assert!(
                                            view.is_send_open(stream).expect("open prefix stream")
                                        );
                                        if view.buffered(stream).expect("pending prefix bytes") != 0
                                        {
                                            return false;
                                        }
                                        let stream =
                                            conn.resolve_send(stream).expect("same stream");
                                        conn.send(stream, SUFFIX).expect("suffix send");
                                        conn.finish(stream).expect("receive EOF");
                                        true
                                    })
                            } else {
                                false
                            };
                            if acknowledged {
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        loop {
                            let mut turn = app.turn(bound)?;
                            let acknowledged = if let Some((mut endpoints, step)) = turn.step() {
                                endpoints
                                    .first
                                    .with_conn(step.now(), readable, |connection| {
                                        let conn = connection.expect("stream source");
                                        conn.view()
                                            .is_send_complete(stream)
                                            .expect("acknowledged stream FIN")
                                    })
                            } else {
                                false
                            };
                            if acknowledged {
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        let mut held = None;
                        let mut attempts = [None; 2];
                        let mut owner = None;
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut endpoints, step)) = turn.step() {
                                for _ in 0..4 {
                                    if held.is_none() {
                                        match endpoints
                                            .client
                                            .recv_stream(step.now())
                                            .expect("stream access")
                                        {
                                            Some((
                                                attempt,
                                                Stream::Readable {
                                                    id,
                                                    data: Some(data),
                                                    end,
                                                },
                                            )) => {
                                                assert_eq!(attempt.slot().index(), 0);
                                                assert_eq!(id, stream);
                                                assert_eq!(data.as_ref(), PREFIX);
                                                assert!(!end);
                                                attempts[0] = Some(attempt);
                                                owner =
                                                    Some((data.as_ref().as_ptr(), data.resident()));
                                                held = Some(data);
                                            }
                                            Some((_, Stream::Writable)) | None => {}
                                            Some(_) => panic!("expected prefix"),
                                        }
                                    }
                                    if attempts[1].is_none()
                                        && let Some((attempt, data)) = endpoints
                                            .client
                                            .recv_datagram(step.now())
                                            .expect("datagram access")
                                    {
                                        assert_eq!(attempt.slot().index(), 1);
                                        assert_eq!(data.as_ref(), b"first");
                                        attempts[1] = Some(attempt);
                                    }
                                    if held.is_some() && attempts[1].is_some() {
                                        break;
                                    }
                                }
                                assert!(
                                    held.is_some() && attempts[1].is_some(),
                                    "opposite-kind sources progress within four pull pairs"
                                );
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut endpoints, step)) = turn.step() {
                                let mut suffix = false;
                                for _ in 0..4 {
                                    match endpoints
                                        .client
                                        .recv_stream(step.now())
                                        .expect("stream access")
                                    {
                                        Some((
                                            attempt,
                                            Stream::Readable {
                                                id,
                                                data: Some(data),
                                                end,
                                            },
                                        )) => {
                                            assert_eq!(Some(attempt), attempts[0]);
                                            assert_eq!(id, stream);
                                            assert_eq!(data.as_ref(), SUFFIX);
                                            assert!(end);
                                            suffix = true;
                                            break;
                                        }
                                        Some((_, Stream::Writable)) | None => {}
                                        Some(_) => panic!("expected suffix"),
                                    }
                                }
                                assert!(
                                    suffix,
                                    "stream progresses while the other datagram remains"
                                );
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut endpoints, step)) = turn.step() {
                                let (attempt, data) = endpoints
                                    .client
                                    .recv_datagram(step.now())
                                    .expect("datagram access")
                                    .expect("retained second datagram");
                                assert_eq!(Some(attempt), attempts[1]);
                                assert_eq!(data.as_ref(), b"queued");
                                assert!(
                                    endpoints
                                        .client
                                        .recv_datagram(step.now())
                                        .expect("empty datagram queue")
                                        .is_none()
                                );
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        let terminal = loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut endpoints, step)) = turn.step() {
                                let id =
                                    endpoints
                                        .first
                                        .with_conn(step.now(), readable, |connection| {
                                            let mut conn = connection.expect("terminal source");
                                            let terminal =
                                                conn.open_bidi().expect("terminal stream");
                                            conn.reset(terminal.send(), RESET[0])
                                                .expect("reset send");
                                            conn.stop(terminal.receive(), STOPPED[0])
                                                .expect("stop send");
                                            conn.try_datagram(b"last".to_vec())
                                                .expect("last datagram");
                                            terminal.id()
                                        });
                                let _ = turn.finish()?;
                                break id;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        };
                        loop {
                            let mut turn = app.turn(bound)?;
                            let acknowledged = if let Some((mut endpoints, step)) = turn.step() {
                                endpoints
                                    .first
                                    .with_conn(step.now(), readable, |connection| {
                                        let conn = connection.expect("terminal source");
                                        conn.view().tx_queued() == 0
                                            && conn.view().unacked(Epoch::Application) == 0
                                    })
                            } else {
                                false
                            };
                            if acknowledged {
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        let mut terminals = 0;
                        while terminals != 3 {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut endpoints, step)) = turn.step()
                                && let Some((attempt, input)) = endpoints
                                    .client
                                    .recv_stream(step.now())
                                    .expect("terminal access")
                            {
                                assert_eq!(Some(attempt), attempts[0]);
                                let bit = match input {
                                    Stream::Reset { id, error_code } => {
                                        assert_eq!(id, terminal);
                                        assert_eq!(error_code, RESET[0]);
                                        1
                                    }
                                    Stream::Stopped { id, error_code } => {
                                        assert_eq!(id, terminal);
                                        assert_eq!(error_code, STOPPED[0]);
                                        2
                                    }
                                    Stream::Writable => 0,
                                    Stream::Readable { .. } => panic!("exact terminal kind"),
                                };
                                assert_eq!(terminals & bit, 0, "one event per terminal");
                                terminals |= bit;
                                let _ = turn.finish()?;
                            } else {
                                turn.wait(bound, Duration::from_millis(10))?;
                            }
                        }
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut endpoints, step)) = turn.step() {
                                assert!(
                                    endpoints
                                        .client
                                        .recv_stream(step.now())
                                        .expect("empty stream queue")
                                        .is_none()
                                );
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        loop {
                            let mut turn = app.turn(bound)?;
                            if let Some((mut endpoints, step)) = turn.step() {
                                let client = &mut endpoints.client;
                                let (attempt, data) = client
                                    .recv_datagram(step.now())
                                    .expect("last datagram")
                                    .expect("independent datagram readiness");
                                assert_eq!(Some(attempt), attempts[0]);
                                assert_eq!(data.as_ref(), b"last");
                                client.seal();
                                client.close_all(step.now());
                                let prefix = held.take().expect("original retained owner");
                                assert_eq!(prefix.as_ref(), PREFIX);
                                assert_eq!(
                                    Some((prefix.as_ref().as_ptr(), prefix.resident())),
                                    owner
                                );
                                drop(prefix);
                                assert_eq!(client.protocol().connected, 3);
                                stop.fire().expect("shutdown signal");
                                let _ = turn.finish()?;
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))?;
                        }
                        app.run_for(TIMEOUT).map(|_| ())
                    },
                );
                assert!(first_events.error.is_none(), "{:?}", first_events.error);
                assert!(second_events.error.is_none(), "{:?}", second_events.error);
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
    assert!(retry.0.get().is_none());
    teardown.verify().expect("receive retirement");
}
