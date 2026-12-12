use dope_core::dope_sys::io::reactor::event::kind::Recv;
use std::{marker, mem, num};

use dope_core::driver::{
    self,
    retained::flight,
    route::{self, Identity, lease, table},
    settings::{self, claim, demands},
};
use o3::{
    base::{cell::region, num::Epoch},
    buffer::{self, resident},
};

use crate::{
    app::creation,
    network::datagram::{
        self, Flight, Tag, packet,
        send::{self, pending},
    },
};

pub(in crate::network::datagram) mod bounds;

pub(in crate::network::datagram) enum Invalid {
    Zero,
    Route(table::Invalid),
}

/// Validated bounds for one datagram endpoint.
#[derive(Clone, Copy)]
pub struct Config<R = Option<num::NonZero<usize>>> {
    pending_sends: bounds::Pending,
    retained_send_bytes: usize,
    in_flight_sends: bounds::Flights,
    retained_receive: R,
}

impl<R: Default> Config<R> {
    /// Validates progress-capable pending and in-flight bounds.
    pub fn new(pending: usize, bytes: usize, flight: usize) -> Result<Self, crate::ConfigError> {
        let pending = bounds::Pending::try_from(pending).map_err(|error| match error {
            Invalid::Zero => crate::ConfigError::DatagramPendingZero,
            Invalid::Route(cause) => crate::ConfigError::DatagramPendingCapacity(cause),
        })?;
        let flight = bounds::Flights::try_from(flight).map_err(|error| match error {
            Invalid::Zero => crate::ConfigError::DatagramFlightZero,
            Invalid::Route(cause) => crate::ConfigError::DatagramFlightCapacity(cause),
        })?;
        Ok(Self {
            pending_sends: pending,
            retained_send_bytes: bytes,
            in_flight_sends: flight,
            retained_receive: R::default(),
        })
    }
}

impl Config {
    /// Bounds retained packets using the final shared driver's physical slot size.
    pub fn retain_slots(mut self, slots: num::NonZero<usize>) -> Self {
        self.retained_receive = Some(slots);
        self
    }
}

/// Single-use startup authority for one datagram route.
#[must_use = "a datagram plan must be declared and consumed by one endpoint"]
pub struct Plan<ID: Identity, M: send::Mode = send::Plain, R = Option<num::NonZero<usize>>> {
    config: Config<R>,
    route: crate::Family<(ID, M)>,
}

impl<ID: Identity, M: send::Mode, R> Plan<ID, M, R> {
    pub const fn new(config: Config<R>) -> Self {
        Self {
            config,
            route: marker::PhantomData,
        }
    }

    /// Exact base claim for callers that extend this route's resources.
    pub const fn claim(&self) -> claim::Claim {
        claim::Claim::new(settings::Routes::singleton::<ID>())
            .files(demands::Files::only_out(demands::Outbound::fixed::<1>()))
            .schedule(settings::Schedule::fixed::<1, 1>())
    }

    fn install<'d, B: buffer::raw::Source>(
        self,
        receive: flight::Capacity,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
        first: Epoch,
        send: &'d mut resident::Domain,
        held: Option<(num::NonZero<usize>, &'d mut resident::Domain)>,
    ) -> Result<datagram::Prepared<'d, ID, B, M>, creation::Error> {
        let config = self.config;
        let bytes = driver.receive().buffer_len().widen();
        let retained = match held {
            Some((slots, domain)) => {
                let cap = slots.checked_mul(bytes).ok_or(creation::Error::Config(
                    crate::ConfigError::DatagramReceiveCapacity { slots, bytes },
                ))?;
                Some((cap, domain))
            }
            None => None,
        };
        let (trunk, leaf) = seed.split();
        let (route, rest) = lease::Claim::new(leaf);
        let budget = match config.retained_send_bytes {
            0 => None,
            bytes => Some(
                send.try_budget(bytes, rest)
                    .map_err(creation::Error::Resident)?
                    .any(),
            ),
        };
        let retain = packet::Retainer::new(match retained {
            Some((cap, domain)) => Some(
                domain
                    .try_budget(cap.get(), trunk)
                    .map_err(creation::Error::Resident)?,
            ),
            None => None,
        });
        let space = driver.driver_ref().targets();
        let pending = pending::Pending::try_new(config.pending_sends.into_table(), first, budget)
            .map_err(creation::Error::Allocation)?;
        let capacity = config.in_flight_sends.into_table();
        let send =
            flight::Need::new(flight::Capacity::table(capacity)).with_tail::<Flight<'d, B, M>>();
        let recv = flight::Need::<Tag<ID, Recv>>::new(receive);
        Ok(datagram::Prepared {
            pending,
            capacity,
            route,
            bytes,
            space,
            flights: recv.pair(send),
            retention: retain,
        })
    }
}

impl<ID: Identity, M: send::Mode> Plan<ID, M, ()> {
    pub fn prepare<'d, B: buffer::raw::Source>(
        self,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
        first: Epoch,
        send: &'d mut resident::Domain,
    ) -> Result<datagram::Prepared<'d, ID, B, M>, creation::Error> {
        self.install(
            flight::Capacity::fixed::<1>(),
            driver,
            seed,
            first,
            send,
            None,
        )
    }
}

impl<ID: Identity, M: send::Mode> Plan<ID, M> {
    pub fn prepare<'d, B: buffer::raw::Source>(
        self,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
        first: Epoch,
        domains: &'d mut (resident::Domain, resident::Domain),
    ) -> Result<datagram::Prepared<'d, ID, B, M>, creation::Error> {
        self.prepare_for(flight::Capacity::fixed::<1>(), driver, seed, first, domains)
    }

    pub(in crate::network::datagram) fn prepare_for<'d, B: buffer::raw::Source>(
        self,
        receive: flight::Capacity,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
        first: Epoch,
        domains: &'d mut (resident::Domain, resident::Domain),
    ) -> Result<datagram::Prepared<'d, ID, B, M>, creation::Error> {
        let held = self
            .config
            .retained_receive
            .map(|slots| (slots, &mut domains.0));
        self.install(receive, driver, seed, first, &mut domains.1, held)
    }
}

const _: () = {
    assert!(mem::size_of::<Plan<route::KeyTag<0>>>() == mem::size_of::<Config>());
    assert!(mem::size_of::<Plan<route::KeyTag<0>, send::Sourced>>() == mem::size_of::<Config>());
    assert!(!mem::needs_drop::<Plan<route::KeyTag<0>>>());
};
