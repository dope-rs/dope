//! Fixed, exclusively owned UDP sockets sharing one bounded send queue.

use o3::base::num::Epoch;
use std::{marker, net, num::NonZero, ops::ControlFlow};

use dope_core::{
    control,
    driver::{
        self,
        retained::flight,
        route::{self, Identity, indices::SlotIndex, table},
        settings::{self, claim, demands},
    },
    executor,
    io::{
        fd::handles,
        socket::{Config, Reuse, install::Install},
    },
    topology::lending,
};
use o3::{
    base::{cell::region, num::bounded},
    buffer::resident,
    depot::{capacity, queue::indexed::fifo::forward},
};

use crate::app::creation;
use crate::network::datagram::{
    Received, Routed, plan, send,
    socket::{self, Receive},
};

mod sealed;
pub mod state;
use state::{Queue, State};

pub trait Handler<'d, ID: Identity> {
    fn packet(
        &mut self,
        queue: Queue<'_, 'd, ID>,
        received: Received<'_, 'd, ID::Path>,
        source: SlotIndex,
    );

    fn sent(&mut self, outcome: send::Outcome);
}

#[pin_project::pin_project]
pub struct App<'d, ID: Identity, H> {
    handler: H,
    #[pin]
    sockets: State<'d, ID>,
}

impl<'d, ID: Identity, H: Handler<'d, ID>> App<'d, ID, H> {
    pub fn new(sockets: State<'d, ID>, handler: H) -> Self {
        Self { handler, sockets }
    }

    pub fn handler(&self) -> &H {
        &self.handler
    }

    pub fn sockets(&self) -> &State<'d, ID> {
        &self.sockets
    }
}

impl<'d, ID: Identity, H> executor::raw::Layout<'d> for App<'d, ID, H> {
    type Scope = marker::PhantomData<ID>;
    type ParkPlan = ();
}

impl<'d, ID: Identity, H: Handler<'d, ID>> lending::Resume<'d> for App<'d, ID, H> {}

impl<'d, ID: Identity, H: Handler<'d, ID>> control::Project<'d> for App<'d, ID, H> {
    type View<'step>
        = &'step H
    where
        Self: 'step,
        'd: 'step;

    fn project<'step>(owner: control::Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        owner.inspect().get_ref().handler()
    }
}

/// One route with a fixed set of exclusively owned datagram sockets.
#[must_use = "a datagram group plan must be declared and consumed once"]
pub struct Plan<ID: Identity> {
    config: plan::Config,
    sockets: bounded::raw::NonZeroU32<1, { route::SLOT_MASK as u32 + 1 }>,
    route: marker::PhantomData<fn() -> ID>,
}

impl<ID: Identity> Plan<ID> {
    /// `sockets` includes the listener at slot zero.
    pub fn try_new(config: plan::Config, sockets: NonZero<u32>) -> Result<Self, table::Invalid> {
        let sockets = table::Capacity::try_nonzero(sockets)?;
        Ok(Self {
            config,
            sockets,
            route: marker::PhantomData,
        })
    }

    pub const fn capacity(&self) -> usize {
        self.sockets.into_usize()
    }

    pub const fn claim(&self) -> claim::Claim {
        claim::Claim::new(settings::Routes::singleton::<ID>())
            .files(demands::Files::only_out(demands::Outbound::new(
                capacity::Count::new(self.sockets.get()),
            )))
            .schedule(settings::Schedule::fixed::<1, 1>())
    }

    /// Binds the listener and distinct ephemeral member sockets before activation.
    pub fn bind<'d>(
        self,
        first: net::SocketAddr,
        mut members: net::SocketAddr,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
        domains: &'d mut (resident::Domain, resident::Domain),
    ) -> Result<State<'d, ID>, creation::Error> {
        members.set_port(0);
        let slots = table::Capacity::from(self.sockets);
        let prepared = plan::Plan::<ID, send::Routed<'d, ID>>::new(self.config)
            .prepare_for::<Routed<'d, ID::Path>>(
                flight::Capacity::table(slots),
                driver,
                seed,
                Epoch::INITIAL,
                domains,
            )?;
        let flights = driver
            .storage()
            .try_flights(prepared.flights)
            .map_err(creation::Error::Allocation)?;
        let (flights, send) = flights.split();
        let (seed, route) = prepared.route.into_seed().split();
        let mut storage =
            forward::Store::try_fill(self.sockets, seed).map_err(creation::Error::Allocation)?;
        let mut members = loop {
            let place = match storage.next() {
                ControlFlow::Continue(place) => place,
                ControlFlow::Break(store) => break store,
            };
            let slot = SlotIndex::from_index(place.position().into_index());
            let (addr, reuse) = if slot == SlotIndex::ZERO {
                (first, (first.port() != 0).then_some(Reuse::Port))
            } else {
                (members, None)
            };
            let config = Config::<false>::for_datagram(reuse);
            let (fd, addr) = Install::bind_udp(driver, addr, config)
                .map_err(dope_net::BindingError::Bootstrap)
                .map_err(creation::Error::Binding)?;
            let target = fd.driver().targets().bind(slot, Epoch::INITIAL);
            let receive = Receive::new(target, &fd);
            storage = place.insert(Member { receive, fd, addr }, ());
        };
        members.first().mark();
        Ok(State {
            members,
            sender: socket::Sender::new(
                prepared.pending,
                prepared.capacity,
                prepared.bytes,
                prepared.space,
                send,
                route,
            ),
            flights,
            deferred: false,
            send_first: false,
        })
    }
}

pub(in crate::network::datagram) struct Member<'d, ID: Identity> {
    pub(in crate::network::datagram) receive: Receive<'d, ID>,
    pub(in crate::network::datagram) fd: handles::Datagram<'d>,
    pub(in crate::network::datagram) addr: net::SocketAddr,
}
