use crate::{
    conn::{
        id,
        life::{options::Options, tls::clients},
        wire::ingress::events,
    },
    errors,
    runtime::{
        mux::{
            auth,
            handler::Handler,
            output::Flight,
            router::{Router, Set, State, ingress},
        },
        routing::Plain,
    },
    stream::release::Sink,
    wire::packet::cid::Id,
};
use dope::core::driver::schedule::clock::{Clock, Moment};
use std::{net::SocketAddr, pin::Pin};

type Mode<'d> = auth::Owned<Plain, id::Driver<'d>>;

/// A driver-bound router whose caller supplies the UDP input and sends its flights.
#[pin_project::pin_project(PinnedDrop)]
pub struct Owned<'d, H, const ID: u8 = 0>
where
    H: Handler<'d, ID, Vec<u8>>,
    for<'h> Pin<&'h mut H>: Sink<id::Handle<id::Driver<'d>, ID>>,
{
    #[pin]
    pub(in crate::runtime::mux) router: Router<'d, H, ID>,
    pub(in crate::runtime::mux) clock: Clock<'d, 'd>,
}

impl<'d, H, const ID: u8> Owned<'d, H, ID>
where
    H: Handler<'d, ID, Vec<u8>>,
    for<'h> Pin<&'h mut H>: Sink<id::Handle<id::Driver<'d>, ID>>,
{
    pub fn state(&self) -> &State<'d, Mode<'d>, H::Connection, ID, Vec<u8>> {
        &self.router.state
    }

    pub fn handler(&self) -> &H {
        self.router.handler()
    }

    pub fn handler_mut(self: Pin<&mut Self>) -> Pin<&mut H> {
        self.project().router.handler_mut()
    }

    pub fn connections(
        self: Pin<&mut Self>,
        now: Moment<'d>,
    ) -> Set<'_, 'd, Mode<'d>, H::Connection, ID, Vec<u8>> {
        self.project().router.connections(now)
    }

    pub fn connect(
        self: Pin<&mut Self>,
        now: Moment<'d>,
        peer: SocketAddr,
        auth: &clients::Authority,
        mut config: Options,
        dcid: &[u8],
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect> {
        self.project()
            .router
            .open(now, peer, auth, &mut config, Id::try_from(dcid)?)
    }

    pub fn recv(
        self: Pin<&mut Self>,
        now: Moment<'d>,
        peer: SocketAddr,
        packet: &mut [u8],
    ) -> Result<(), errors::Receive>
    where
        for<'h, 'p> Pin<&'h mut H>: events::Sink<id::Handle<id::Driver<'d>, ID>, &'p SocketAddr>,
    {
        ingress::receive(
            self.project().router.project(),
            peer,
            packet,
            (),
            now.into_raw(),
        )
    }

    pub fn try_output<'r>(
        self: Pin<&'r mut Self>,
        now: Moment<'d>,
    ) -> Result<&'r mut impl Iterator<Item = Flight>, errors::Transmit<id::Driver<'d>, ID>> {
        self.project().router.try_output(now)
    }
}

#[pin_project::pinned_drop]
impl<'d, H, const ID: u8> PinnedDrop for Owned<'d, H, ID>
where
    H: Handler<'d, ID, Vec<u8>>,
    for<'h> Pin<&'h mut H>: Sink<id::Handle<id::Driver<'d>, ID>>,
{
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        let mut router = this.router;
        let now = this.clock.now().into_raw();
        while router.state.table.registry.active != 0 {
            router.as_mut().retire(now);
        }
    }
}
