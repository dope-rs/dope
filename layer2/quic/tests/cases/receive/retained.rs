use crate::assert_live;
use crate::common::{
    peer,
    receive::{Events, State, take_pair},
    recovery,
    suite::peers::tls,
};
use dope::{
    core::{
        control,
        driver::{
            route::Id,
            schedule::clock,
            settings::{self, claim::Needs},
        },
        executor::session,
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        life::{
            accept,
            options::Options,
            tls::{clients, servers},
        },
        output::transmit::Admission,
        stream::event::Item,
    },
    errors::SendFailure,
    proto::{cid::Rotation, param},
    runtime::{
        endpoint::{
            self, client,
            config::Config,
            owner::{self, pool},
            server,
        },
        receive,
    },
    stream::RecvBuffer,
    wire::stream,
};
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, harness::scenario::TIMEOUT};
use o3::buffer::Residency;
use std::{net::SocketAddr, num::NonZero, ops::ControlFlow, time::Duration};

const CID: [u8; 8] = [0x31; 8];
const ENDPOINT: Config = Config {
    max_conns: 1,
    outgoing_capacity: 16,
    outgoing_bytes_capacity: 1 << 16,
    packet_buffer_slots: 16,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

enum Pending {
    Queue,
    Queued,
    Compact,
    CompactRead,
    Large,
    LargeRead,
    Stream,
    StreamRead { data: stream::Id, gate: stream::Id },
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct Receiver<'d> {
    #[pin]
    #[app(control)]
    server: endpoint::Endpoint<'d, 0, Events<'d, 0, State<'d>>, RecvBuffer<'d>>,
    #[pin]
    #[app(control)]
    client: endpoint::Endpoint<'d, 1, Events<'d, 1, ()>, RecvBuffer<'d>>,
    #[dispatcher(state)]
    connect: Option<(SocketAddr, clients::Authority, param::Set)>,
    #[dispatcher(state)]
    pending: Option<Pending>,
    #[dispatcher(state)]
    stop: Option<shutdown::Trigger>,
    #[dispatcher(schedule)]
    timeout: clock::Deadline<'d>,
}

impl<'d> Receiver<'d> {
    fn coordinate(mut this: receiver_coord::Fields<'_, 'd>) -> control::Flow {
        if this.stop.is_none() {
            return control::Flow::Idle;
        }
        let now = this.step.now();
        assert!(!this.timeout.is_due(now), "receive owner deadline");
        if let Some((peer, auth, params)) = this.connect.take() {
            this.client
                .connect(now, peer, &auth, params, CID.to_vec())
                .expect("owned native connection");
        }
        let (Some(server), Some(client)) =
            (this.server.handler().ready, this.client.handler().ready)
        else {
            return control::Flow::Idle;
        };
        let Some(step) = this.pending.take() else {
            return control::Flow::Idle;
        };
        let pending = &mut *this.pending;
        let sender = &mut this.client;
        let flow = this.server.connections(now).run(server, |conn| {
            let (state, mut conn) = conn.expect("original receive connection");
            match step {
                Pending::Queue => {
                    assert_live(sender.connections(now), client, |mut conn| {
                        let payload = vec![0x51; 32];
                        let pointer = payload.as_ptr();
                        let capacity = payload.capacity();
                        let failed =
                            Tracker::fail_after(0, || conn.packets().try_datagram(payload))
                                .err()
                                .expect("first pending allocation");
                        let payload = match failed {
                            SendFailure::Admission(payload, Admission::Datagrams(_)) => payload,
                            error => panic!("pending allocation failure: {error:?}"),
                        };
                        assert_eq!(payload.as_ptr(), pointer);
                        assert_eq!(payload.capacity(), capacity);
                        assert_eq!(payload, [0x51; 32]);
                        conn.packets()
                            .try_datagram(payload)
                            .expect("same packet owner retries");
                    });
                    *pending = Some(Pending::Queued);
                }
                Pending::Queued => {
                    let Some(bytes) = conn.packets().pop_datagram() else {
                        *pending = Some(Pending::Queued);
                        return control::Flow::Idle;
                    };
                    assert_eq!(bytes.as_ref(), &[0x51; 32]);
                    assert!(
                        conn.packets().pop_datagram().is_none(),
                        "one admitted DATAGRAM"
                    );
                    *pending = Some(Pending::Compact);
                }
                Pending::Compact => {
                    assert_live(sender.connections(now), client, |mut conn| {
                        conn.packets()
                            .try_datagram(b"compact".to_vec())
                            .expect("compact payload");
                        conn.packets()
                            .try_datagram(b"owner lifetime barrier".to_vec())
                            .expect("next input");
                    });
                    *pending = Some(Pending::CompactRead);
                }
                Pending::CompactRead => {
                    let (first, barrier) = match take_pair(&mut state.datagram, &mut conn) {
                        ControlFlow::Break(pair) => pair,
                        ControlFlow::Continue(flow) => {
                            *pending = Some(Pending::CompactRead);
                            return flow;
                        }
                    };
                    assert_eq!(barrier.as_ref(), b"owner lifetime barrier");
                    assert_eq!(first.as_ref(), b"compact");
                    assert_eq!(first.resident(), b"compact".len());
                    *pending = Some(Pending::Large);
                }
                Pending::Large => {
                    assert_live(sender.connections(now), client, |mut conn| {
                        conn.packets()
                            .try_datagram(vec![0xa5; 1000])
                            .expect("large payload");
                        conn.packets()
                            .try_datagram(b"owner lifetime barrier".to_vec())
                            .expect("next input");
                    });
                    *pending = Some(Pending::LargeRead);
                }
                Pending::LargeRead => {
                    let (first, barrier) = match take_pair(&mut state.datagram, &mut conn) {
                        ControlFlow::Break(pair) => pair,
                        ControlFlow::Continue(flow) => {
                            *pending = Some(Pending::LargeRead);
                            return flow;
                        }
                    };
                    assert_eq!(barrier.as_ref(), b"owner lifetime barrier");
                    assert_eq!(first.as_ref(), &[0xa5; 1000]);
                    assert!(first.resident() >= ENDPOINT.packet_buffer_bytes as usize);
                    *pending = Some(Pending::Stream);
                }
                Pending::Stream => {
                    let (data, gate) = assert_live(sender.connections(now), client, |mut conn| {
                        let data = conn.sender().open_uni().expect("data stream");
                        let gate = conn.sender().open_uni().expect("next stream");
                        conn.sender()
                            .send(data, &[0xd8; 1000])
                            .expect("stream payload");
                        conn.sender().finish(data).expect("stream FIN");
                        conn.sender()
                            .send(gate, b"retained stream lifetime barrier")
                            .expect("next input");
                        conn.sender().finish(gate).expect("barrier FIN");
                        (data.id(), gate.id())
                    });
                    *pending = Some(Pending::StreamRead { data, gate });
                }
                Pending::StreamRead { data, gate } => {
                    let stream = loop {
                        match conn.receiver().poll_event() {
                            Some(Item::Writable) => {}
                            Some(Item::Readable { id }) => break id,
                            None => {
                                *pending = Some(Pending::StreamRead { data, gate });
                                return control::Flow::Idle;
                            }
                            _ => panic!("retained stream event"),
                        }
                    };
                    let Some(held) = state.held_stream.take() else {
                        assert_eq!(stream.id(), data);
                        let held = conn.receiver().hold(stream).expect("first stream owner");
                        state.held_stream = Some(held.detach(&mut conn));
                        *pending = Some(Pending::StreamRead { data, gate });
                        return control::Flow::More;
                    };
                    assert_eq!(stream.id(), gate);
                    let barrier = conn.receiver().recv(stream, ()).expect("next stream owner");
                    assert_eq!(barrier.as_ref(), b"retained stream lifetime barrier");
                    let first = match held.release(&mut conn) {
                        Ok(first) => first,
                        Err(failure) => {
                            let kind = failure.kind();
                            state.held_stream = Some(failure.into_inner());
                            panic!("same original receive origin: {kind:?}");
                        }
                    };
                    assert_eq!(first.as_ref(), &[0xd8; 1000]);
                    assert!(first.resident() >= ENDPOINT.packet_buffer_bytes as usize);
                }
            }
            control::Flow::More
        });
        if this.pending.is_none() {
            this.stop
                .take()
                .expect("one shutdown")
                .fire()
                .expect("shutdown");
            return control::Flow::Idle;
        }
        flow
    }
}

#[test]
fn retains_receive_owners() {
    let (signing, key) = peer::raw(0x52).expect("original identity");
    let auth = tls::client(key).expect("client TLS");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(2048))
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(2)
        .try_build()
        .expect("original receive parameters");
    let bind = ([127, 0, 0, 1], 0).into();
    let server = server::Plan::<0, receive::Adaptive>::new(
        bind,
        signing.server().expect("server TLS"),
        Options::try_from(params.clone()).expect("server options"),
        ENDPOINT,
    )
    .expect("server plan");
    let client = client::Plan::<1, receive::Adaptive>::new(bind, ENDPOINT).expect("client plan");
    let settings = Needs::from_tree(&(server.as_ref(), client.as_ref()))
        .expect("endpoint claims")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(64_u32).expect("original receive slots"),
            Len::try_from(ENDPOINT.packet_buffer_bytes).expect("original receive capacity"),
        )))
        .expect("native resources");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    Executor(source, settings).run(
        &mut teardown,
        |core| {
            let (server, client, timeout) = {
                let driver = core.driver();
                let timeout = driver
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(Duration::from_secs(2))
                    .expect("original receive deadline");
                let server = server
                    .bind(Events::default(), driver)
                    .expect("installed server");
                let client = client
                    .bind(Events::default(), driver)
                    .expect("installed client");
                (server, client, timeout)
            };
            let peer = server.local_addr();
            session::Session::run_for(
                core,
                Receiver {
                    server,
                    client,
                    timeout,
                    connect: Some((peer, auth, params)),
                    pending: Some(Pending::Queue),
                    stop: Some(stop),
                },
                TIMEOUT,
                |app| {
                    let result = app.run(TIMEOUT);
                    let state = app.inspect();
                    for error in [
                        &state.get_ref().server.handler().error,
                        &state.get_ref().client.handler().error,
                    ] {
                        assert!(error.is_none(), "{error:?}");
                    }
                    assert!(
                        app.inspect().get_ref().stop.is_none(),
                        "original owners consumed"
                    );
                    result.map(|_| ())
                },
            )
            .expect("native session retirement")
            .expect("receive application");
        },
        |native| native.expect("driver retirement"),
    );
    teardown
        .verify()
        .expect("both endpoint receives retire once");
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct Pooled<'d, 'tls> {
    #[pin]
    #[app(control)]
    server: endpoint::Endpoint<
        'd,
        0,
        Events<'d, 0, Option<RecvBuffer<'d>>>,
        RecvBuffer<'d>,
        endpoint::Idle,
        owner::Pooled<'tls>,
    >,
    #[pin]
    #[app(control)]
    client: endpoint::Endpoint<
        'd,
        1,
        Events<'d, 1, ()>,
        RecvBuffer<'d>,
        endpoint::Idle,
        owner::Pooled<'tls>,
    >,
    #[dispatcher(state)]
    connect: Option<(SocketAddr, &'tls clients::Pool, param::Set)>,
    #[dispatcher(state)]
    payload: Option<Vec<u8>>,
    #[dispatcher(state)]
    stop: Option<shutdown::Trigger>,
    #[dispatcher(schedule)]
    timeout: clock::Deadline<'d>,
}

impl<'d, 'tls> Pooled<'d, 'tls> {
    fn coordinate(mut this: pooled_coord::Fields<'_, 'd, 'tls>) -> control::Flow {
        if this.stop.is_none() {
            return control::Flow::Idle;
        }
        let now = this.step.now();
        assert!(!this.timeout.is_due(now), "pooled receive deadline");
        if let Some((peer, pool, params)) = this.connect.take() {
            this.client
                .pool_connect(now, peer, pool, params, CID.to_vec())
                .expect("same one-slot TLS pool connection");
        }
        let (Some(server), Some(client)) =
            (this.server.handler().ready, this.client.handler().ready)
        else {
            return control::Flow::Idle;
        };
        if let Some(payload) = this.payload.take() {
            assert_live(this.client.connections(now), client, |mut conn| {
                conn.packets()
                    .try_datagram(payload)
                    .expect("pooled payload");
                conn.packets()
                    .try_datagram(b"pooled owner lifetime barrier".to_vec())
                    .expect("next input");
            });
            return control::Flow::More;
        }
        let stop = &mut *this.stop;
        this.server.connections(now).run(server, |conn| {
            let (state, mut conn) = conn.expect("original pooled receive connection");
            let (first, barrier) = match take_pair(state, &mut conn) {
                ControlFlow::Break(pair) => pair,
                ControlFlow::Continue(flow) => return flow,
            };
            assert_eq!(barrier.as_ref(), b"pooled owner lifetime barrier");
            assert_eq!(first.as_ref(), &[0x7c; 1000]);
            assert!(first.resident() >= ENDPOINT.packet_buffer_bytes as usize);
            stop.take().expect("one shutdown").fire().expect("shutdown");
            control::Flow::Idle
        })
    }
}

#[test]
fn reuses_pooled_tls() {
    let (signing, key) = peer::raw(0x63).expect("original pooled identity");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(2048))
        .try_build()
        .expect("original pooled parameters");
    let auth = accept::Authority::new(
        signing.server().expect("server TLS"),
        Options::try_from(params.clone()).expect("pooled options"),
    )
    .expect("pooled authority");
    let srv_pool = servers::Pool::<0>::new(auth, NonZero::<usize>::MIN);
    let cli_pool = clients::Pool::new(tls::client(key).expect("client TLS"), NonZero::<usize>::MIN);
    for _ in 0..2 {
        let bind = ([127, 0, 0, 1], 0).into();
        let server = endpoint::Plan::<0, receive::Adaptive>::new(ENDPOINT).expect("server plan");
        let client =
            client::Plan::<1, receive::Adaptive>::new(bind, ENDPOINT).expect("client plan");
        let settings = Needs::from_tree(&(&server, client.as_ref()))
            .expect("endpoint claims")
            .apply_exact(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(64_u32).expect("original receive slots"),
                Len::try_from(ENDPOINT.packet_buffer_bytes).expect("original receive capacity"),
            )))
            .expect("native resources");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        Executor(source, settings).run(
            &mut teardown,
            |core| {
                let (server, client, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(2))
                        .expect("original pooled deadline");
                    let server = pool::Binding::new(&srv_pool)
                        .bind(bind, Events::default(), server, driver)
                        .expect("installed pooled server");
                    let client = client
                        .bind(Events::default(), driver)
                        .expect("installed pooled client");
                    (server, client, timeout)
                };
                let peer = server.local_addr();
                session::Session::run_for(
                    core,
                    Pooled {
                        server,
                        client,
                        timeout,
                        connect: Some((peer, &cli_pool, params.clone())),
                        payload: Some(vec![0x7c; 1000]),
                        stop: Some(stop),
                    },
                    TIMEOUT,
                    |app| {
                        let result = app.run(TIMEOUT);
                        let state = app.inspect();
                        for error in [
                            &state.get_ref().server.handler().error,
                            &state.get_ref().client.handler().error,
                        ] {
                            assert!(error.is_none(), "{error:?}");
                        }
                        assert!(
                            app.inspect().get_ref().stop.is_none(),
                            "pooled owners consumed"
                        );
                        result.map(|_| ())
                    },
                )
                .expect("pooled session retirement")
                .expect("pooled native application");
            },
            |native| native.expect("driver retirement"),
        );
        teardown
            .verify()
            .expect("both pooled endpoint receives retire once");
    }
}
