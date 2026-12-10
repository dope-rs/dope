use dope_core::dope_sys::io::reactor::event::kind::Recv;
use std::{marker, mem, num};

use dope_core::driver::{
    self,
    retained::flight,
    route::{self, Identity, table},
    settings::{self, claim, demands},
};
use o3::buffer;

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
pub struct Config {
    pending_sends: bounds::Pending,
    retained_send_bytes: usize,
    in_flight_sends: bounds::Flights,
    retained_receive: Option<num::NonZero<usize>>,
}

impl Config {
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
            retained_receive: None,
        })
    }

    /// Bounds retained packets using the final shared driver's physical slot size.
    pub fn retain_slots(mut self, slots: num::NonZero<usize>) -> Self {
        self.retained_receive = Some(slots);
        self
    }

    pub(super) const fn domains(&self) -> settings::Domain {
        match (
            self.retained_send_bytes == 0,
            self.retained_receive.is_none(),
        ) {
            (true, true) => settings::Domain::ZERO,
            (false, false) => settings::Domain::fixed::<2>(),
            (true, false) | (false, true) => settings::Domain::ONE,
        }
    }
}

/// Single-use startup authority for one datagram route.
#[must_use = "a datagram plan must be declared and consumed by one endpoint"]
pub struct Plan<ID: Identity, M: send::Mode = send::Plain> {
    config: Config,
    route: crate::Family<(ID, M)>,
}

impl<ID: Identity, M: send::Mode> Plan<ID, M> {
    pub const fn new(config: Config) -> Self {
        Self {
            config,
            route: marker::PhantomData,
        }
    }

    /// Exact base claim for callers that extend this route's resources.
    pub const fn claim(&self) -> claim::Claim {
        claim::Claim::new(settings::Routes::singleton::<ID>())
            .files(demands::Files::only_out(demands::Outbound::fixed::<1>()))
            .domains(self.config.domains())
            .schedule(settings::Schedule::fixed::<1, 1>())
    }

    pub fn prepare<'d, B: buffer::raw::Source>(
        self,
        driver: &mut driver::Local<'d>,
    ) -> Result<datagram::Prepared<'d, ID, B, M>, creation::Error> {
        self.prepare_for(flight::Capacity::fixed::<1>(), driver)
    }

    pub(in crate::network::datagram) fn prepare_for<'d, B: buffer::raw::Source>(
        self,
        receive: flight::Capacity,
        driver: &mut driver::Local<'d>,
    ) -> Result<datagram::Prepared<'d, ID, B, M>, creation::Error> {
        let config = self.config;
        let bytes = driver.receive().buffer_len().widen();
        let retained =
            match config.retained_receive {
                Some(slots) => slots.checked_mul(bytes).map(num::NonZero::get).ok_or(
                    creation::Error::Config(crate::ConfigError::DatagramReceiveCapacity {
                        slots,
                        bytes,
                    }),
                )?,
                None => 0,
            };
        let budget = datagram::Prepared::<ID, B, M>::budget(config.retained_send_bytes, driver)?;
        let retain =
            packet::Retainer::new(datagram::Prepared::<ID, B, M>::budget(retained, driver)?);
        let space = driver.driver_ref().targets();
        let pending = pending::Pending::try_new(config.pending_sends.into_table(), budget)
            .map_err(creation::Error::Allocation)?;
        let send = flight::Need::new(flight::Capacity::table(config.in_flight_sends.into_table()))
            .with_tail::<Flight<'d, B, M>>();
        let recv = flight::Need::<Tag<ID, Recv>>::new(receive);
        Ok(datagram::Prepared {
            pending,
            capacity: config.in_flight_sends.into_table(),
            bytes,
            space,
            flights: recv.pair(send),
            retention: retain,
        })
    }
}

const _: () = {
    assert!(mem::size_of::<Plan<route::KeyTag<0>>>() == mem::size_of::<Config>());
    assert!(mem::size_of::<Plan<route::KeyTag<0>, send::Sourced>>() == mem::size_of::<Config>());
    assert!(!mem::needs_drop::<Plan<route::KeyTag<0>>>());
};
