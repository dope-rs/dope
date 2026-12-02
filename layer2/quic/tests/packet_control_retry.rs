pub mod common;

use common::peer;

struct ControlEvents<'d, const ID: u8> {
    handle: Option<dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, ID>>,
}

impl<'d, const ID: u8>
    dope_quic::runtime::mux::handler::Handler<'d, ID, Vec<u8>, dope_quic::conn::id::Driver<'d>>
    for ControlEvents<'d, ID>
{
    type Connection = ();
    type Writable = dope_quic::runtime::mux::handler::writable::Off;
    const PULL_STREAMS: bool = true;

    fn create<'scope>(
        self: std::pin::Pin<&'scope mut Self>,
        _: dope_quic::conn::scope::Access<'scope, 'd, ID, Vec<u8>>,
        handle: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, ID>,
    ) -> Option<()> {
        self.get_mut().handle = Some(handle);
        Some(())
    }
}

impl<'h, 'd, const ID: u8>
    dope_quic::stream::release::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, ID>,
    > for std::pin::Pin<&'h mut ControlEvents<'d, ID>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'h, 'peer, 'd, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, ID>,
        &'peer std::net::SocketAddr,
    > for std::pin::Pin<&'h mut ControlEvents<'d, ID>>
{
}

enum RetryProgress {
    Send,
    Delivered {
        ids: Vec<dope_quic::wire::stream::Id>,
        seen: usize,
    },
    Retired {
        events: usize,
    },
    Read {
        id: dope_quic::wire::stream::Id,
        bytes: usize,
    },
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct ControlRetry<'d> {
    #[pin]
    #[app(control)]
    server: dope_quic::runtime::endpoint::Endpoint<'d, 0, ControlEvents<'d, 0>>,
    #[pin]
    #[app(control)]
    client: dope_quic::runtime::endpoint::Endpoint<'d, 1, ControlEvents<'d, 1>>,
    #[dispatcher(state)]
    connect: Option<(
        std::net::SocketAddr,
        dope_quic::conn::life::tls::clients::Authority,
        dope_quic::conn::life::options::Options,
    )>,
    #[dispatcher(state)]
    pending: Option<RetryProgress>,
    #[dispatcher(state)]
    stop: Option<dope::runtime::shutdown::Trigger>,
}

impl<'d> ControlRetry<'d> {
    fn coordinate(mut this: control_retry_coord::Fields<'_, 'd>) -> dope::core::control::Flow {
        use dope::core::control::Flow;
        use dope_quic::{
            conn::stream::{Error, event::Item},
            errors::Code,
        };

        if this.stop.is_none() {
            return Flow::Idle;
        }
        let now = this.step.now();
        if let Some((peer, authority, options)) = this.connect.take() {
            this.client
                .connect_with(now, peer, &authority, options, vec![0x42; 8])
                .expect("original client options");
        }
        let (Some(server), Some(client)) =
            (this.server.handler().handle, this.client.handler().handle)
        else {
            return Flow::Idle;
        };
        let Some(progress) = this.pending.take() else {
            return Flow::Idle;
        };
        *this.pending = match progress {
            RetryProgress::Send => {
                let ids = this.client.with_conn(now, client, |connection| {
                    let mut conn = connection.expect("client connection");
                    let first = match conn.open_uni() {
                        Err(Error::NotEstablished) => return None,
                        result => result.expect("first original stream"),
                    };
                    conn.send(first, b"x").expect("first payload");
                    let mut ids = vec![first.id()];
                    for _ in 1..33 {
                        let stream = conn.open_uni().expect("original stream credit");
                        conn.send(stream, b"x").expect("original payload credit");
                        ids.push(stream.id());
                    }
                    Some(ids)
                });
                Some(match ids {
                    Some(ids) => RetryProgress::Delivered { ids, seen: 0 },
                    None => RetryProgress::Send,
                })
            }
            RetryProgress::Delivered { mut ids, mut seen } => {
                this.server.with_conn(now, server, |connection| {
                    let mut conn = connection.expect("receiving connection");
                    while let Some(event) = conn.poll_event() {
                        match event {
                            Item::Writable => {}
                            Item::Readable { id } => {
                                if let Some(index) =
                                    ids[seen..].iter().position(|waiting| *waiting == id.id())
                                {
                                    ids.swap(seen, seen + index);
                                    seen += 1;
                                }
                            }
                            _ => panic!("original payload event"),
                        }
                    }
                    if seen == ids.len() {
                        for &id in &ids {
                            let stream = conn.resolve_recv(id).expect("received direction");
                            conn.stop(stream, Code::ZERO).expect("queued STOP");
                        }
                        let reverse = conn.open_uni().expect("reverse stream");
                        conn.reset(reverse, Code::ZERO).expect("queued RESET");
                    }
                });
                Some(if seen == ids.len() {
                    RetryProgress::Retired { events: 0 }
                } else {
                    RetryProgress::Delivered { ids, seen }
                })
            }
            RetryProgress::Retired { mut events } => {
                let next = this.client.with_conn(now, client, |connection| {
                    let mut conn = connection.expect("stopped sender");
                    while let Some(event) = conn.poll_event() {
                        match event {
                            Item::Writable => {}
                            Item::Stopped { error_code, .. } | Item::Reset { error_code, .. } => {
                                assert_eq!(error_code, Code::ZERO);
                                events += 1;
                            }
                            _ => panic!("original terminal event"),
                        }
                    }
                    assert!(events <= 34);
                    if events != 34 {
                        return None;
                    }
                    let stream = match conn.open_uni() {
                        Err(Error::PeerLimit | Error::Capacity) => return None,
                        result => result.expect("returned stream capacity"),
                    };
                    conn.send(stream, &[0x5a; 33])
                        .expect("returned connection credit");
                    Some(stream.id())
                });
                Some(match next {
                    Some(id) => RetryProgress::Read { id, bytes: 0 },
                    None => RetryProgress::Retired { events },
                })
            }
            RetryProgress::Read { id, mut bytes } => {
                this.server.with_conn(now, server, |connection| {
                    let mut conn = connection.expect("credit-restored receiver");
                    while let Some(event) = conn.poll_event() {
                        let stream = match event {
                            Item::Writable => continue,
                            Item::Readable { id: stream } => stream,
                            _ => panic!("resumed stream event"),
                        };
                        assert_eq!(stream.id(), id);
                        loop {
                            let (held, eof) = conn.hold_eof(stream);
                            assert!(!eof);
                            let Some(held) = held else { break };
                            let data = held.as_ref();
                            assert!(!data.is_empty());
                            bytes += data.len();
                            assert!(bytes <= 33 && data.iter().all(|&byte| byte == 0x5a));
                            held.release(&mut conn);
                        }
                    }
                });
                if bytes == 33 {
                    this.stop
                        .take()
                        .expect("one shutdown")
                        .fire()
                        .expect("shutdown");
                    None
                } else {
                    Some(RetryProgress::Read { id, bytes })
                }
            }
        };
        Flow::Idle
    }
}

#[test]
fn full_journal_sends_before_retry() {
    use common::{recovery, suite::peers::tls};
    use dope::{
        core::{
            driver::{life::domain, route::Id},
            executor::session,
        },
        runtime::shutdown,
    };
    use dope_quic::runtime::endpoint::{client, server};
    use dope_test::harness::scenario::TIMEOUT;

    let config = peer::Config::new(1024, 33, 0, 33);
    let options = config
        .try_build()
        .expect("original server options")
        .into_builder()
        .control::<32>()
        .try_build()
        .expect("bounded control journal");
    let client_options = config.try_build().expect("original client options");
    let (identity, key) = peer::raw(0x39).expect("raw identity");
    let server = server::Plan::<0>::new(
        common::retry::BIND,
        identity.server().expect("server TLS"),
        options,
        common::runtime::loopback::ENDPOINT,
    )
    .expect("native server");
    let client = client::Plan::<1>::new(common::retry::BIND, common::runtime::loopback::ENDPOINT)
        .expect("native client");
    let settings = common::retry::Events::settings(64, (server.as_ref(), client.as_ref()))
        .expect("both endpoint claims");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let (server, client) = {
                    let driver = core.driver();
                    (
                        server
                            .bind(ControlEvents { handle: None }, driver)
                            .expect("server"),
                        client
                            .bind(ControlEvents { handle: None }, driver)
                            .expect("client"),
                    )
                };
                let remote = server.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(
                    &mut completion,
                    ControlRetry {
                        server,
                        client,
                        connect: Some((
                            remote,
                            tls::client(key).expect("client TLS"),
                            client_options,
                        )),
                        pending: Some(RetryProgress::Send),
                        stop: Some(stop),
                    },
                    TIMEOUT,
                    |app| {
                        let result = app.run_for(TIMEOUT);
                        assert!(
                            app.inspect().get_ref().stop.is_none(),
                            "native control and credit progress"
                        );
                        result.map(|_| ())
                    },
                )
                .expect("native session retirement")
                .expect("control retry application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown
        .verify()
        .expect("both endpoint completion and cancellation");
}
