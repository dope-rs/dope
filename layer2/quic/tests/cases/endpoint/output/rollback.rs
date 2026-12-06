use crate::assert_live;
use crate::common::suite::drive::{Step, once, until, wait_for};
use crate::common::{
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
            session::PROPAGATE,
        },
    },
    runtime::shutdown,
};
use dope_quic::conn::life::options::capacity::Capacity;
use dope_quic::{
    conn::{
        Epoch,
        life::options::{self, Options},
        output::transmit::{Admission, Error},
    },
    proto::param,
    runtime::{
        endpoint::{client, config::Config, server},
        mux::{builder::Plan, handler::Shape},
        receive,
    },
};
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, harness::scenario::TIMEOUT};
use o3::depot::capacity::Reason;
use std::time::Duration;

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
            {
                let mut draft: options::Config = Default::default();
                draft.path.params = params.clone();
                draft.path.max_pmtu = 1200;
                draft.journals.stream = Capacity::constant::<1024>();
                Options::try_from(draft)
            }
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
        let auth = tls::client(public).expect("client authority");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let settings = retry::Events::settings(32, (serve.as_ref(), dial.as_ref()))
            .expect("native endpoint claims");
        recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()])
            .try_run(Executor(source, settings), |core| {
                let mut srv_log = Events {
                    accepted: Vec::with_capacity(64),
                    settled: Vec::with_capacity(64),
                    transmitted: Vec::with_capacity(1),
                    ..Events::default()
                };
                let mut cli_log = Events {
                    accepted: Vec::with_capacity(64),
                    settled: Vec::with_capacity(64),
                    transmitted: Vec::with_capacity(1),
                    ..Events::default()
                };
                let (server, client, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = TIMEOUT.into();
                    let server = serve.bind(&mut srv_log, driver).expect("server endpoint");
                    let client = dial.bind(&mut cli_log, driver).expect("client endpoint");
                    (server, client, bound)
                };
                let remote = server.local_addr();
                let local = client.local_addr();
                PROPAGATE
                    .run_for(core, Pair { server, client }, TIMEOUT, |app| {
                        let cli_id = once(
                            app,
                            bound,
                            Duration::from_millis(1),
                            |Step(mut peers, step)| {
                                peers
                                    .client
                                    .connect(
                                        step.now(),
                                        remote,
                                        &auth,
                                        {
                                            let mut draft: options::Config = Default::default();
                                            draft.path.params = params.clone();
                                            draft.path.max_pmtu = 1200;
                                            draft.journals.stream = Capacity::constant::<1024>();
                                            Options::try_from(draft)
                                        }
                                        .expect("bounded journal options"),
                                        1u64.to_be_bytes().to_vec(),
                                    )
                                    .expect("native connection")
                            },
                        )
                        .expect("connect");
                        let srv_id =
                            until(app, bound, Duration::from_millis(1), |Step(peers, _)| {
                                assert!(peers.client.handler().transmitted.is_empty());
                                assert!(peers.server.handler().transmitted.is_empty());
                                if peers.client.handler().established.len() == 1
                                    && peers.server.handler().established.len() == 1
                                {
                                    let handle = peers.server.handler().established[0];
                                    let client =
                                        peers.client.inspect(cli_id).expect("established client").2;
                                    let server =
                                        peers.server.inspect(handle).expect("established server").2;
                                    if client.output().lifecycle.state.is_ready()
                                        && [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                                            .into_iter()
                                            .all(|epoch| {
                                                client
                                                    .output()
                                                    .recovery
                                                    .packet_journals
                                                    .count(epoch)
                                                    == 0
                                                    && server
                                                        .output()
                                                        .recovery
                                                        .packet_journals
                                                        .count(epoch)
                                                        == 0
                                            })
                                        && peers.client.handler().accepted.len()
                                            == peers.client.handler().settled.len()
                                        && peers.server.handler().accepted.len()
                                            == peers.server.handler().settled.len()
                                    {
                                        return Some(handle);
                                    }
                                }
                                None
                            })
                            .expect("handshake");
                        let (activity, ids) = loop {
                            let mut turn = app.turn(bound).expect("stream admission turn");
                            if let Some((mut peers, step)) = turn.step() {
                                peers.client.enable_gso().expect("native GSO");
                                {
                                    let mut view = peers.client.view();
                                    let events = view.as_mut().get_mut();
                                    events.accepted.clear();
                                    events.settled.clear();
                                    events.transmitted.clear();
                                }
                                {
                                    let mut view = peers.server.view();
                                    let events = view.as_mut().get_mut();
                                    events.accepted.clear();
                                    events.settled.clear();
                                    events.transmitted.clear();
                                    events.streams.clear();
                                }
                                let mut ids = Vec::with_capacity(STREAMS);
                                assert_live(
                                    peers.client.connections(step.now()),
                                    cli_id,
                                    |mut conn| {
                                        for ordinal in 0..STREAMS {
                                            let stream = conn
                                                .sender()
                                                .open_uni()
                                                .expect("negotiated stream count");
                                            conn.sender()
                                                .send(stream, &[ordinal as u8; BYTES])
                                                .expect("stream flow credit");
                                            conn.sender().finish(stream).expect("stream FIN");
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
                        let (srv_err, cli_err) = once(
                            app,
                            bound,
                            Duration::from_millis(1),
                            |Step(mut peers, _)| {
                                let srv_err = {
                                    let mut view = peers.server.view();
                                    let events = view.as_mut().get_mut();
                                    assert!(events.transmitted.len() <= 1);
                                    events.transmitted.pop().map(|error| {
                                        assert_eq!(*error.connection(), srv_id);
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
                                let cli_err = {
                                    let mut view = peers.client.view();
                                    let events = view.as_mut().get_mut();
                                    assert!(events.transmitted.len() <= 1);
                                    events.transmitted.pop().map(|error| {
                                        assert_eq!(*error.connection(), cli_id);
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
                                    srv_err.is_none() || cli_err.is_none(),
                                    "one rejected allocation"
                                );
                                (srv_err, cli_err)
                            },
                        )
                        .expect("transmit observation");
                        if srv_err.is_none() && cli_err.is_none() {
                            let mut remain = ids.as_slice();
                            let mut bytes = Vec::new();
                            wait_for(
                                app,
                                bound,
                                Duration::from_millis(1),
                                |Step(mut peers, step)| {
                                    assert!(peers.client.handler().transmitted.is_empty());
                                    assert!(peers.server.handler().transmitted.is_empty());
                                    assert_live(
                                        peers.server.connections(step.now()),
                                        srv_id,
                                        |mut conn| {
                                            while let Some((&id, rest)) = remain.split_first() {
                                                let stream = conn
                                                    .registry()
                                                    .resolve_recv(id)
                                                    .expect("original stream direction");
                                                conn.receiver()
                                                    .recv(stream, &mut bytes)
                                                    .expect("committed receive");
                                                if !conn.registry().is_recv_eof(stream) {
                                                    break;
                                                }
                                                assert_eq!(bytes, [id.number() as u8; BYTES]);
                                                assert_eq!(
                                                    conn.receiver()
                                                        .recv(stream, &mut bytes)
                                                        .expect("drained receive"),
                                                    0,
                                                );
                                                bytes.clear();
                                                remain = rest;
                                            }
                                        },
                                    );
                                    remain.is_empty()
                                },
                            )
                            .expect("stream receive");
                            wait_for(app, bound, Duration::from_millis(1), |Step(peers, _)| {
                                assert!(peers.client.handler().transmitted.is_empty());
                                assert!(peers.server.handler().transmitted.is_empty());
                                let conn = peers
                                    .client
                                    .inspect(cli_id)
                                    .expect("acknowledging client")
                                    .2;
                                ids.iter()
                                    .copied()
                                    .all(|id| conn.try_done(id).expect("local send direction"))
                            })
                            .expect("stream ACK");
                        }
                        let packets =
                            until(app, bound, Duration::from_millis(1), |Step(peers, _)| {
                                let client = peers.client.handler();
                                let server = peers.server.handler();
                                assert!(client.transmitted.is_empty());
                                assert!(server.transmitted.is_empty());
                                assert!(client.error.is_none(), "{:?}", client.error);
                                assert!(server.error.is_none(), "{:?}", server.error);
                                if (cli_err.is_none() || peers.client.is_empty())
                                    && (srv_err.is_none() || peers.server.is_empty())
                                    && client.accepted.len() == client.settled.len()
                                    && server.accepted.len() == server.settled.len()
                                {
                                    if cli_err.is_some() {
                                        assert!(peers.client.inspect(cli_id).is_none());
                                    }
                                    if srv_err.is_some() {
                                        assert!(peers.server.inspect(srv_id).is_none());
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
                                                segment_size: stride,
                                                datagrams: messages,
                                            } => {
                                                let width = usize::from(stride.get());
                                                let count = messages.get();
                                                assert!(width <= 1200);
                                                assert!(*bytes > (count - 1) * width);
                                                assert!(*bytes <= count * width);
                                                packets += count;
                                            }
                                        }
                                    }
                                    if matches!(
                                        &cli_err,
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
                                        matches!(shape, Shape::Segmented { datagrams: messages, .. }
                                        if messages.get() > 1)
                                    }) {
                                        observed = true;
                                    }
                                    return Some(packets);
                                }
                                None
                            })
                            .expect("native ownership completion");
                        complete =
                            srv_err.is_none() && cli_err.is_none() && activity.allocations < budget;
                        attempts.push((budget, srv_err, cli_err, packets));
                        stop.fire().expect("shutdown");
                        app.run(TIMEOUT).map(|_| ())
                    })
                    .expect("session retirement")
                    .expect("native application");
                assert!(srv_log.error.is_none(), "{:?}", srv_log.error);
                assert!(srv_log.transmitted.is_empty(), "{:?}", srv_log.transmitted);
                assert!(cli_log.error.is_none(), "{:?}", cli_log.error);
                assert!(cli_log.transmitted.is_empty(), "{:?}", cli_log.transmitted);
            })
            .expect("driver retirement")
            .expect("native retirement");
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
