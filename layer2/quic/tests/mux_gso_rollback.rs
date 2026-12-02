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
    conn::{
        Epoch,
        life::options::Options,
        output::transmit::{Admission, Error},
    },
    proto::param,
    runtime::{
        endpoint::{client, config::Config, server},
        mux::{builder::Plan, handler::Shape},
        receive,
    },
};
use dope_test::{alloc::Tracker, harness::scenario::TIMEOUT};
use o3::depot::capacity::Reason;
use std::time::Duration;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn journal_keeps_prefix() {
    const STREAMS: usize = 160;
    const BYTES: usize = 40;
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1 << 20)
        .stream_uni(4096)
        .uni_count(STREAMS as u64)
        .try_build()
        .expect("bounded stream parameters");
    let mut observed = false;
    let mut complete = false;
    let mut attempts = Vec::new();
    for budget in 0..32 {
        let (signing, public) = peer::raw(0x47).expect("server identity");
        let standard = Plan::standard();
        let serve = server::Plan::<0, receive::Copied>::new(
            BIND,
            signing.server().expect("server TLS"),
            Options::builder()
                .params(params.clone())
                .max_pmtu(1200)
                .stream::<1024>()
                .try_build()
                .expect("bounded journal options"),
            Config {
                max_conns: standard.connections(),
                outgoing_capacity: 64,
                outgoing_bytes_capacity: standard.bytes(),
                packet_buffer_bytes: 1200,
                ..ENDPOINT
            },
        )
        .expect("server plan");
        let dial = client::Plan::<1>::new(
            BIND,
            Config {
                max_conns: 1,
                outgoing_capacity: 64,
                outgoing_bytes_capacity: 1 << 20,
                packet_buffer_bytes: 1200,
                ..ENDPOINT
            },
        )
        .expect("client plan");
        let authority = tls::client(public).expect("client authority");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(
            source,
            DriverEvents::settings(32, (serve.as_ref(), dial.as_ref()))
                .expect("native endpoint claims"),
        );
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        let mut native = domain::Teardown::default();
        generation
            .run(
                &mut native,
                (),
                (),
                |(), _, core| {
                    let mut server_events = Events {
                        accepted: Vec::with_capacity(64),
                        settled: Vec::with_capacity(64),
                        transmitted: Vec::with_capacity(1),
                        ..Events::default()
                    };
                    let mut client_events = Events {
                        accepted: Vec::with_capacity(64),
                        settled: Vec::with_capacity(64),
                        transmitted: Vec::with_capacity(1),
                        ..Events::default()
                    };
                    let (server, client, bound) = {
                        let driver = core.driver();
                        let bound: Bound<Span> = TIMEOUT.into();
                        let server = serve
                            .bind(&mut server_events, driver)
                            .expect("server endpoint");
                        let client = dial
                            .bind(&mut client_events, driver)
                            .expect("client endpoint");
                        (server, client, bound)
                    };
                    let remote = server.local_addr();
                    let local = client.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, Pair { server, client }, TIMEOUT, |app| {
                        let client_handle = loop {
                            let mut turn = app.turn(bound).expect("connect turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                let handle = endpoints
                                    .client
                                    .connect_with(
                                        step.now(),
                                        remote,
                                        &authority,
                                        Options::builder()
                                            .params(params.clone())
                                            .max_pmtu(1200)
                                            .stream::<1024>()
                                            .try_build()
                                            .expect("bounded journal options"),
                                        1u64.to_be_bytes().to_vec(),
                                    )
                                    .expect("native connection");
                                let _ = turn.finish().expect("finish connection");
                                break handle;
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("connect wait");
                        };
                        let server_handle = loop {
                            let mut turn = app.turn(bound).expect("handshake turn");
                            if let Some((endpoints, _)) = turn.step() {
                                assert!(endpoints.client.handler().transmitted.is_empty());
                                assert!(endpoints.server.handler().transmitted.is_empty());
                                if endpoints.client.handler().established.len() == 1
                                    && endpoints.server.handler().established.len() == 1
                                {
                                    let handle = endpoints.server.handler().established[0];
                                    let client = endpoints
                                        .client
                                        .inspect(client_handle)
                                        .expect("established client")
                                        .2;
                                    let server = endpoints
                                        .server
                                        .inspect(handle)
                                        .expect("established server")
                                        .2;
                                    if client.is_ready()
                                        && [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                                            .into_iter()
                                            .all(|epoch| {
                                                client.unacked(epoch) == 0
                                                    && server.unacked(epoch) == 0
                                            })
                                        && endpoints.client.handler().accepted.len()
                                            == endpoints.client.handler().settled.len()
                                        && endpoints.server.handler().accepted.len()
                                            == endpoints.server.handler().settled.len()
                                    {
                                        let _ =
                                            turn.finish().expect("finish handshake observations");
                                        break handle;
                                    }
                                }
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("handshake wait");
                        };
                        let (activity, ids) = loop {
                            let mut turn = app.turn(bound).expect("stream admission turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                endpoints.client.enable_gso().expect("native GSO");
                                {
                                    let mut view = endpoints.client.view();
                                    let events = view.as_mut().get_mut();
                                    events.accepted.clear();
                                    events.settled.clear();
                                    events.transmitted.clear();
                                }
                                {
                                    let mut view = endpoints.server.view();
                                    let events = view.as_mut().get_mut();
                                    events.accepted.clear();
                                    events.settled.clear();
                                    events.transmitted.clear();
                                    events.streams.clear();
                                }
                                let mut ids = Vec::with_capacity(STREAMS);
                                endpoints.client.with_conn(
                                    step.now(),
                                    client_handle,
                                    |connection| {
                                        let mut conn = connection.expect("established sender");
                                        for ordinal in 0..STREAMS {
                                            let stream =
                                                conn.open_uni().expect("negotiated stream count");
                                            conn.send(stream, &[ordinal as u8; BYTES])
                                                .expect("stream flow credit");
                                            conn.finish(stream).expect("stream FIN");
                                            ids.push(stream.id());
                                        }
                                    },
                                );
                                let (result, activity) = Tracker::activity(|| {
                                    Tracker::fail_after(budget, || turn.finish())
                                });
                                let _ = result.expect("native park and commit");
                                break (activity, ids);
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("stream admission wait");
                        };
                        let (server_cause, client_cause) = loop {
                            let mut turn = app.turn(bound).expect("transmit observation turn");
                            if let Some((mut endpoints, _)) = turn.step() {
                                let server_cause = {
                                    let mut view = endpoints.server.view();
                                    let events = view.as_mut().get_mut();
                                    assert!(events.transmitted.len() <= 1);
                                    events.transmitted.pop().map(|error| {
                                        assert_eq!(*error.connection(), server_handle);
                                        assert!(
                                            matches!(
                                                error.cause(),
                                                Error::Admission(
                                                    Admission::Payload { .. }
                                                        | Admission::Stream {
                                                            reason: Reason::Allocation(_),
                                                            ..
                                                        }
                                                        | Admission::Packet {
                                                            reason: Reason::Allocation(_),
                                                            ..
                                                        }
                                                )
                                            ),
                                            "exact native allocation cause: {error:?}"
                                        );
                                        error.into_parts().1
                                    })
                                };
                                let client_cause = {
                                    let mut view = endpoints.client.view();
                                    let events = view.as_mut().get_mut();
                                    assert!(events.transmitted.len() <= 1);
                                    events.transmitted.pop().map(|error| {
                                        assert_eq!(*error.connection(), client_handle);
                                        assert!(
                                            matches!(
                                                error.cause(),
                                                Error::Admission(
                                                    Admission::Payload { .. }
                                                        | Admission::Stream {
                                                            reason: Reason::Allocation(_),
                                                            ..
                                                        }
                                                        | Admission::Packet {
                                                            reason: Reason::Allocation(_),
                                                            ..
                                                        }
                                                )
                                            ),
                                            "exact native allocation cause: {error:?}"
                                        );
                                        error.into_parts().1
                                    })
                                };
                                assert!(
                                    server_cause.is_none() || client_cause.is_none(),
                                    "one rejected allocation"
                                );
                                let _ = turn.finish().expect("finish transmit observations");
                                break (server_cause, client_cause);
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("transmit observation wait");
                        };
                        if server_cause.is_none() && client_cause.is_none() {
                            let mut remaining = ids.as_slice();
                            loop {
                                let mut turn = app.turn(bound).expect("stream receive turn");
                                if let Some((mut endpoints, step)) = turn.step() {
                                    assert!(endpoints.client.handler().transmitted.is_empty());
                                    assert!(endpoints.server.handler().transmitted.is_empty());
                                    endpoints.server.with_conn(
                                        step.now(),
                                        server_handle,
                                        |connection| {
                                            let mut conn =
                                                connection.expect("receiving connection");
                                            while let Some((&id, rest)) = remaining.split_first() {
                                                let stream = conn
                                                    .resolve_recv(id)
                                                    .expect("original stream direction");
                                                if !conn.is_recv_eof(stream) {
                                                    break;
                                                }
                                                assert_eq!(
                                                    conn.recv_owned(stream)
                                                        .expect("committed receive")
                                                        .expect("each original payload"),
                                                    [id.number() as u8; BYTES],
                                                );
                                                assert!(conn.is_recv_eof(stream));
                                                assert!(
                                                    conn.recv_owned(stream)
                                                        .expect("drained receive")
                                                        .is_none()
                                                );
                                                remaining = rest;
                                            }
                                        },
                                    );
                                    if remaining.is_empty() {
                                        let _ = turn.finish().expect("finish stream observations");
                                        break;
                                    }
                                }
                                turn.wait(bound, Duration::from_millis(1))
                                    .expect("stream receive wait");
                            }
                            loop {
                                let mut turn = app.turn(bound).expect("stream ACK turn");
                                if let Some((endpoints, _)) = turn.step() {
                                    assert!(endpoints.client.handler().transmitted.is_empty());
                                    assert!(endpoints.server.handler().transmitted.is_empty());
                                    let conn = endpoints
                                        .client
                                        .inspect(client_handle)
                                        .expect("acknowledging client")
                                        .2;
                                    if ids.iter().copied().all(|id| {
                                        conn.is_send_complete(id).expect("local send direction")
                                    }) {
                                        let _ =
                                            turn.finish().expect("finish stream ACK observations");
                                        break;
                                    }
                                }
                                turn.wait(bound, Duration::from_millis(1))
                                    .expect("stream ACK wait");
                            }
                        }
                        let packets = loop {
                            let mut turn =
                                app.turn(bound).expect("native ownership completion turn");
                            if let Some((endpoints, _)) = turn.step() {
                                let client = endpoints.client.handler();
                                let server = endpoints.server.handler();
                                assert!(client.transmitted.is_empty());
                                assert!(server.transmitted.is_empty());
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
                                assert_eq!(client.certificates, 0);
                                assert_eq!(server.certificates, 0);
                                if (client_cause.is_none() || endpoints.client.len() == 0)
                                    && (server_cause.is_none() || endpoints.server.len() == 0)
                                    && client.accepted.len() == client.settled.len()
                                    && server.accepted.len() == server.settled.len()
                                {
                                    if client_cause.is_some() {
                                        assert!(endpoints.client.inspect(client_handle).is_none());
                                    }
                                    if server_cause.is_some() {
                                        assert!(endpoints.server.inspect(server_handle).is_none());
                                    }
                                    for (accepted, settled, address) in [
                                        (&client.accepted, &client.settled, remote),
                                        (&server.accepted, &server.settled, local),
                                    ] {
                                        assert!(accepted.iter().all(|(to, _, _)| *to == address));
                                        assert!(
                                            settled.iter().all(|(to, ptr, len)| *to == address
                                                && *ptr != 0
                                                && *len != 0)
                                        );
                                        assert_eq!(
                                            accepted
                                                .iter()
                                                .map(|(_, bytes, _)| *bytes)
                                                .sum::<usize>(),
                                            settled.iter().map(|(_, _, len)| *len).sum::<usize>(),
                                        );
                                    }
                                    let mut packets = 0;
                                    for (_, bytes, shape) in &client.accepted {
                                        assert!(*bytes != 0);
                                        match shape {
                                            Shape::Plain => {
                                                assert!(*bytes <= 1200);
                                                packets += 1;
                                            }
                                            Shape::Segmented {
                                                segment_size,
                                                datagrams,
                                            } => {
                                                let width = usize::from(segment_size.get());
                                                let count = datagrams.get();
                                                assert!(width <= 1200);
                                                assert!(*bytes > (count - 1) * width);
                                                assert!(*bytes <= count * width);
                                                packets += count;
                                            }
                                        }
                                    }
                                    if matches!(
                                        &client_cause,
                                        Some(Error::Admission(
                                            Admission::Stream {
                                                reason: Reason::Allocation(_),
                                                ..
                                            } | Admission::Packet {
                                                reason: Reason::Allocation(_),
                                                ..
                                            }
                                        ))
                                    ) && client.accepted.iter().any(|(_, _, shape)| {
                                        matches!(shape, Shape::Segmented { datagrams, .. }
                                        if datagrams.get() > 1)
                                    }) {
                                        observed = true;
                                    }
                                    let _ = turn.finish().expect("finish ownership observations");
                                    break packets;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("native ownership wait");
                        };
                        complete = server_cause.is_none()
                            && client_cause.is_none()
                            && activity.allocations < budget;
                        attempts.push((budget, server_cause, client_cause, packets));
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
        if complete {
            break;
        }
    }
    assert!(
        complete,
        "allocation prefix exceeded the original bound: {attempts:?}"
    );
    assert!(
        observed,
        "no journal allocation failure retained a native GSO prefix: {attempts:?}"
    );
}
