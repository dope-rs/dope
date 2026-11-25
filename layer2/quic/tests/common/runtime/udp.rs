use std::time::Instant;

use crate::common;
use dope::{
    core::driver::{
        route::Id,
        settings::{self, claim::Needs},
    },
    manifold::app::Host,
    runtime::executor::session,
};
use dope_quic::{
    conn::life::options::Options,
    runtime::endpoint::{config::Config, server},
};
use dope_test::{
    fibers,
    harness::{peer::udp::Socket, scenario::TIMEOUT},
    scope::{Driver, Run},
};
use std::{net::SocketAddr, ops::ControlFlow, pin::Pin};

use dope::{core::io::datagram::ReceiveError, manifold::network::datagram::RejectCause};
use dope_quic::{
    conn::{id, output::transmit},
    runtime::mux::handler::{
        self,
        hook::{
            life::create,
            set,
            wire::{cert, ingress, packet, socket, udp},
            writable,
        },
        net,
    },
    stream::RecvBuffer,
};
use o3::buffer::resident::Shared;

pub const REQUESTS: [&[u8]; 4] = [&[b'A'; 74], b"M", &[b'B'; 74], &[0]];

#[derive(Debug)]
pub enum Failure {
    Receive(ReceiveError),
    Transmit(transmit::Error),
    Certificate(rustls::Error),
}

pub struct Capture<'d, S = set::On> {
    socket: std::marker::PhantomData<fn() -> S>,
    pub peer: SocketAddr,
    pub size: usize,
    pub classified: usize,
    pub settled: usize,
    pub ingress: usize,
    pub rejected: bool,
    pub pending: Option<net::Owner<id::Driver<'d>>>,
    pub pointer: *const u8,
    pub packet_errors: usize,
    pub failure: Option<Failure>,
}

impl<'d, S> handler::Handler<0, RecvBuffer<'d, false>, Shared<'d>, id::Driver<'d>>
    for Capture<'d, S>
where
    S: set::Select<
            Self,
            Target: socket::Sink<0, RecvBuffer<'d, false>, Shared<'d>, id::Driver<'d>, Self>,
        >,
{
    type Connection = ();
    type Create = create::Unit;
    type Events = set::Set<
        set::Off,
        set::Off,
        set::Off,
        set::Off,
        set::Off,
        S,
        set::On,
        packet::On,
        set::Off,
        set::Off,
        set::Off,
        writable::Off,
        udp::On<4>,
    >;
}

impl<'d, S> udp::Sink<0, RecvBuffer<'d, false>, Shared<'d>, id::Driver<'d>> for Capture<'d, S>
where
    Self: handler::Handler<0, RecvBuffer<'d, false>, Shared<'d>, id::Driver<'d>>,
    S: set::Select<Self>,
{
    fn udp(
        mut self: Pin<&mut Self>,
        source: SocketAddr,
        bytes: &[u8],
    ) -> ControlFlow<Option<Vec<u8>>> {
        assert_eq!(source, self.peer);
        assert!(self.pending.is_none(), "classification precedes settlement");
        if S::ENABLED {
            assert_eq!(self.settled, self.classified.div_ceil(2));
        }
        assert_eq!(bytes, REQUESTS[self.classified]);
        self.classified += 1;
        match bytes {
            b"M" => ControlFlow::Break(None),
            [0] => ControlFlow::Continue(()),
            _ => {
                let reply = vec![bytes[0]; self.size];
                self.pointer = reply.as_ptr();
                ControlFlow::Break(Some(reply))
            }
        }
    }
}

impl<'d> socket::Sink<0, RecvBuffer<'d, false>, Shared<'d>, id::Driver<'d>> for Capture<'d> {
    fn socket<'scope>(event: socket::Event<'scope, Self, 0, id::Driver<'d>>) {
        let (mut this, event) = event.into_parts();
        match event {
            net::Event::Accepted(accepted) => {
                assert!(this.pending.replace(accepted.owner()).is_none());
                assert_eq!(accepted.destination(), this.peer);
                assert_eq!(accepted.bytes(), this.size);
                assert!(!accepted.shape().is_segmented());
            }
            net::Event::Transferred(transfer) => {
                assert!(this.pending == Some(transfer.from()));
                this.pending = Some(transfer.to());
            }
            net::Event::Settled(done) => {
                assert!(this.pending.take() == Some(done.owner()));
                assert_eq!(done.destination(), this.peer);
                assert_eq!(
                    done.payload().as_ptr(),
                    this.pointer,
                    "original reply allocation"
                );
                assert_eq!(done.payload(), vec![b'A' + this.settled as u8; this.size]);
                assert!(matches!(done.outcome(), net::Outcome::Sent(_)));
                this.settled += 1;
            }
            net::Event::Rejected { error, .. } => {
                assert!(
                    matches!(error, RejectCause::Resident { required, available }
                    if required.get() == this.size && available == 2400)
                );
                assert!(!this.rejected);
                this.rejected = true;
            }
            net::Event::Receive { error, .. } => {
                this.failure.get_or_insert(Failure::Receive(error));
            }
            net::Event::Transmit(error) => {
                this.failure
                    .get_or_insert(Failure::Transmit(error.into_parts().1));
            }
        }
    }
}

impl<'d, S> ingress::Sink<0, RecvBuffer<'d, false>, Shared<'d>, id::Driver<'d>> for Capture<'d, S> {
    fn ingress<'scope, 'driver>(event: ingress::Event<'scope, 'driver, Self>) {
        let (mut this, packet) = event.into_parts();
        assert_eq!(packet.source(), this.peer);
        assert_eq!(packet.bytes(), 1);
        assert_eq!(this.classified, 4);
        this.ingress += 1;
    }
}

impl<'d, S> packet::Sink<0, RecvBuffer<'d, false>, Shared<'d>, id::Driver<'d>> for Capture<'d, S> {
    fn packet(event: packet::Event<'_, Self>) {
        let (mut this, source, _, len) = event.into_parts();
        assert_eq!(source, this.peer);
        assert_eq!(len, 1);
        this.packet_errors += 1;
    }
}

impl<'d, S> cert::Sink<0, id::Driver<'d>> for Capture<'d, S> {
    fn certificate(event: cert::Event<'_, '_, Self, 0, id::Driver<'d>>) {
        let (mut this, _, _, error) = event.into_parts();
        this.failure
            .get_or_insert(Failure::Certificate(error.clone()));
    }
}

pub fn exercise<S>(size: usize)
where
    for<'d> S: set::Select<
            Capture<'d, S>,
            Target: socket::Sink<
                0,
                RecvBuffer<'d, false>,
                Shared<'d>,
                id::Driver<'d>,
                Capture<'d, S>,
            >,
        >,
{
    let sender = Socket::bind(([127, 0, 0, 1], 0).into()).expect("peer socket");
    sender.read_wait(Some(TIMEOUT)).expect("bounded receive");
    let peer = sender.local_addr().expect("peer address");
    let plan = server::Plan::<0>::new(
        ([127, 0, 0, 1], 0).into(),
        common::peer::raw(0x36)
            .expect("identity")
            .0
            .server()
            .expect("server TLS"),
        Options::default(),
        common::routing::CONFIG,
    )
    .expect("retained server plan");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claims")
        .apply_exact(Config::driver(settings::Datagram::fixed::<2, 1200>()))
        .expect("driver configuration");
    let mut teardown = common::recovery::Teardown::new([Id::fixed::<0>()]);
    let address = Driver::new(settings).run(
        (),
        Run::new(|_, mut session| {
            let endpoint = plan
                .bind(
                    Capture::<S> {
                        socket: std::marker::PhantomData,
                        peer,
                        size,
                        classified: 0,
                        settled: 0,
                        ingress: 0,
                        rejected: false,
                        pending: None,
                        pointer: std::ptr::null(),
                        packet_errors: 0,
                        failure: None,
                    },
                    &mut session.driver(),
                )
                .expect("native endpoint");
            let address = endpoint.local_addr();
            let requests = if size == 90 {
                &REQUESTS[..]
            } else {
                &REQUESTS[..1]
            };
            for packet in requests {
                assert_eq!(
                    sender.send_to(packet, address).expect("request"),
                    packet.len()
                );
            }
            let mut finish = session::Completion::new();
            session
                .with_quiesce(&mut finish, Host::new(endpoint), TIMEOUT, |mut app| {
                    let deadline = Instant::now() + TIMEOUT;
                    loop {
                        let complete = app.inspect(Host::manifold, |endpoint| {
                            let events = endpoint.handler();
                            assert!(events.failure.is_none(), "{:?}", events.failure);
                            if size == 90 {
                                events.ingress == 1
                            } else {
                                events.rejected
                            }
                        });
                        if complete {
                            break;
                        }
                        assert!(Instant::now() < deadline, "native raw progress");
                        fibers::TEST
                            .try_run(&mut app, fibers::Yield::new())
                            .expect("native receive and completion");
                    }
                    app.inspect(Host::manifold, |endpoint| {
                        let events = endpoint.handler();
                        assert!(events.pending.is_none());
                        if size == 90 {
                            assert_eq!(
                                (events.classified, events.settled, events.packet_errors),
                                (
                                    4,
                                    if <S as set::Select<Capture<'_, S>>>::ENABLED {
                                        2
                                    } else {
                                        0
                                    },
                                    0
                                )
                            );
                            assert!(!events.rejected);
                        } else {
                            assert_eq!(
                                (events.classified, events.settled, events.ingress),
                                (1, 0, 0)
                            );
                        }
                    });
                })
                .expect("endpoint retirement");
            address
        }),
        teardown.observe(),
        |result| {
            *result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("driver retirement")
        },
    );
    teardown.verify().expect("native receive retirement");
    if size == 90 {
        for byte in [b'A', b'B'] {
            let mut bytes = [0; 90];
            assert_eq!(sender.recv_from(&mut bytes).expect("reply"), (90, address));
            assert_eq!(bytes, [byte; 90]);
        }
    }
}
