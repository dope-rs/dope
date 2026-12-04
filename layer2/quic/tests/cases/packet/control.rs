use crate::common::{peer, retry, runtime::loopback};
use dope::core::{control, executor::Build as _};
use dope::runtime::shutdown;
use dope_quic::conn::life::options::capacity::Capacity;
use dope_quic::runtime::mux::handler::Delivery;
use dope_quic::{
    conn::{
        id,
        life::{options::Options, tls::clients},
        scope::Access,
        wire::ingress::events,
    },
    runtime::{
        endpoint::Endpoint,
        mux::handler::{self, writable},
    },
    stream::release,
    wire::stream,
};
use o3::buffer::hold::evidence;
use std::{net::SocketAddr, pin::Pin};

struct Events<'d, const ID: u8> {
    handle: Option<id::Handle<id::Driver<'d>, ID>>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for Events<'d, ID> {
    type Connection = ();
    type Writable = writable::Off;
    const STREAMS: Delivery = Delivery::Pull;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        self.get_mut().handle = Some(handle);
        Ok(())
    }
}

impl<'h, 'd, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&'h mut Events<'d, ID>>
{
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd, const ID: u8> events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&'h mut Events<'d, ID>>
{
}

enum RetryProgress {
    Send,
    Delivered { ids: Vec<stream::Id>, seen: usize },
    Retired { events: usize },
    Read { id: stream::Id, bytes: usize },
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct ControlRetry<'d> {
    #[pin]
    #[app(control)]
    server: Endpoint<'d, 0, Events<'d, 0>>,
    #[pin]
    #[app(control)]
    client: Endpoint<'d, 1, Events<'d, 1>>,
    #[dispatcher(state)]
    connect: Option<(SocketAddr, clients::Authority, Options)>,
    #[dispatcher(state)]
    pending: Option<RetryProgress>,
    #[dispatcher(state)]
    stop: Option<shutdown::Trigger>,
}

impl<'d> ControlRetry<'d> {
    fn coordinate(mut this: control_retry_coord::Fields<'_, 'd>) -> control::Flow {
        use control::Flow;
        use dope_quic::{
            conn::stream::{Error, event::Item},
            errors::Code,
        };

        if this.stop.is_none() {
            return Flow::Idle;
        }
        let now = this.step.now();
        if let Some((peer, auth, options)) = this.connect.take() {
            this.client
                .connect(now, peer, &auth, options, vec![0x42; 8])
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
                let ids = this.client.connections(now).run(client, |access| {
                    let (_, mut conn) = access.expect("client connection");
                    let first = match conn.sender().open_uni() {
                        Err(Error::NotEstablished) => return None,
                        result => result.expect("first original stream"),
                    };
                    conn.sender().send(first, b"x").expect("first payload");
                    let mut ids = vec![first.id()];
                    for _ in 1..33 {
                        let stream = conn.sender().open_uni().expect("original stream credit");
                        conn.sender()
                            .send(stream, b"x")
                            .expect("original payload credit");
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
                this.server.connections(now).run(server, |access| {
                    let (_, mut conn) = access.expect("receiving connection");
                    while let Some(event) = conn.receiver().poll_event() {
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
                            let stream = conn
                                .registry()
                                .resolve_recv(id)
                                .expect("received direction");
                            conn.sender().stop(stream, Code::ZERO).expect("queued STOP");
                        }
                        let reverse = conn.sender().open_uni().expect("reverse stream");
                        conn.sender()
                            .reset(reverse, Code::ZERO, &mut ())
                            .expect("queued RESET");
                    }
                });
                Some(if seen == ids.len() {
                    RetryProgress::Retired { events: 0 }
                } else {
                    RetryProgress::Delivered { ids, seen }
                })
            }
            RetryProgress::Retired { mut events } => {
                let next = this.client.connections(now).run(client, |access| {
                    let (_, mut conn) = access.expect("stopped sender");
                    while let Some(event) = conn.receiver().poll_event() {
                        match event {
                            Item::Writable => {}
                            Item::Stopped {
                                error_code: code, ..
                            }
                            | Item::Reset {
                                error_code: code, ..
                            } => {
                                assert_eq!(code, Code::ZERO);
                                events += 1;
                            }
                            _ => panic!("original terminal event"),
                        }
                    }
                    assert!(events <= 34);
                    if events != 34 {
                        return None;
                    }
                    let stream = match conn.sender().open_uni() {
                        Err(Error::PeerLimit | Error::Capacity) => return None,
                        result => result.expect("returned stream capacity"),
                    };
                    conn.sender()
                        .send(stream, &[0x5a; 33])
                        .expect("returned connection credit");
                    Some(stream.id())
                });
                Some(match next {
                    Some(id) => RetryProgress::Read { id, bytes: 0 },
                    None => RetryProgress::Retired { events },
                })
            }
            RetryProgress::Read { id, mut bytes } => {
                this.server.connections(now).run(server, |access| {
                    let (_, mut conn) = access.expect("credit-restored receiver");
                    while let Some(event) = conn.receiver().poll_event() {
                        let stream = match event {
                            Item::Writable => continue,
                            Item::Reset {
                                id: old,
                                error_code: code,
                            } => {
                                assert_eq!(code, Code::ZERO);
                                assert!(
                                    old.id().kind() == id.kind() && old.id().number() < id.number()
                                );
                                continue;
                            }
                            Item::Readable { id: stream } => stream,
                            _ => panic!("resumed stream event"),
                        };
                        assert_eq!(stream.id(), id);
                        loop {
                            let (held, eof) = conn.receiver().hold_eof(stream);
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
fn recycles_control_credit() {
    use crate::common::{recovery, suite::peers::tls};
    use dope::core::{driver::route::Id, executor::session};
    use dope_quic::runtime::{
        endpoint::{client, server},
        receive,
    };
    use dope_test::harness::scenario::TIMEOUT;

    let config = peer::Config::new(1024, 33, 0, 33);
    let mut options = config.try_build().expect("original server options");
    options.journals.control = Capacity::constant::<32>();
    let cli_opts = config.try_build().expect("original client options");
    let (identity, key) = peer::raw(0x39).expect("raw identity");
    let server = server::Plan::<0, receive::Copied>::new(
        retry::BIND,
        identity.server().expect("server TLS"),
        options,
        loopback::ENDPOINT,
    )
    .expect("native server");
    let client = client::Plan::<1>::new(retry::BIND, loopback::ENDPOINT).expect("native client");
    let settings = retry::Events::settings(64, (server.as_ref(), client.as_ref()))
        .expect("both endpoint claims");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let (server, client) = {
                let driver = core.driver();
                (
                    server
                        .bind(Events { handle: None }, driver)
                        .expect("server"),
                    client
                        .bind(Events { handle: None }, driver)
                        .expect("client"),
                )
            };
            let remote = server.local_addr();
            session::Session::run_for(
                core,
                ControlRetry {
                    server,
                    client,
                    connect: Some((remote, tls::client(key).expect("client TLS"), cli_opts)),
                    pending: Some(RetryProgress::Send),
                    stop: Some(stop),
                },
                TIMEOUT,
                |app| {
                    let result = app.run(TIMEOUT);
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
        |native| native.expect("native driver retirement"),
    );
    teardown
        .verify()
        .expect("both endpoint completion and cancellation");
}
