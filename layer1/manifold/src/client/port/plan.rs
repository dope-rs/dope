use std::{marker, num};

use dope_core::driver::route::Identity;
use dope_net::link::egress::{Config, Credit, Entries, Resident, data, lane};
use o3::{alloc, base::cell::region};

use crate::{
    client::port::{Port, error},
    network::conn::egress::metadata::arena,
};

/// Construction-time retained staging policy for one payload type.
pub struct Plan<B> {
    lanes: lane::Capacity,
    retained: Config,
    payload: marker::PhantomData<fn(B) -> B>,
}

impl<B> Clone for Plan<B> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<B> Copy for Plan<B> {}

impl<B> Plan<B> {
    pub const fn new(lanes: usize, retained: Config) -> Result<Self, error::Plan> {
        let Some(lanes) = num::NonZero::<usize>::new(lanes) else {
            return Err(error::Plan::Lanes {
                actual: 0,
                minimum: 1,
                maximum: lane::Count::MAXIMUM,
            });
        };
        let lanes = match lane::Capacity::try_new(lanes) {
            Ok(lanes) => lanes,
            Err(cause) => {
                return Err(error::Plan::Lanes {
                    actual: cause.actual().get(),
                    minimum: 1,
                    maximum: lane::Count::MAXIMUM,
                });
            }
        };
        if retained.entries().is_empty() {
            return Err(error::Plan::Entries {
                actual: 0,
                minimum: 1,
            });
        }
        Ok(Self {
            lanes,
            retained,
            payload: marker::PhantomData,
        })
    }

    /// Builds a runtime-lane plan from already proven shared capacity.
    pub fn from_shared(
        lanes: num::NonZero<usize>,
        entries: num::NonZero<u32>,
        bytes: u32,
    ) -> Result<Self, lane::Count> {
        let lanes = lane::Capacity::try_new(lanes)?;
        Ok(Self {
            lanes,
            retained: Config::shared(Credit::new(
                Entries::new(entries.get()),
                Resident::new(bytes),
            )),
            payload: marker::PhantomData,
        })
    }

    /// Builds a shared retained arena with one entry per compile-time lane.
    pub fn shared<const LANES: usize>(bytes: u32) -> Self {
        let lanes = lane::Capacity::fixed::<LANES>();
        Self {
            lanes,
            retained: Config::shared(Credit::new(
                Entries::new(LANES as u32),
                Resident::new(bytes),
            )),
            payload: marker::PhantomData,
        }
    }

    pub fn prepare<'d, ID: Identity>(
        self,
        token: &region::Token<region::Identity<'d>>,
    ) -> Result<Port<'d, B, ID>, alloc::Error>
    where
        B: data::raw::Payload<'d>,
    {
        let store = arena::Store::try_lanes(self.retained, self.lanes)?;
        Port::try_new(store, token)
    }

    pub const fn capacity(&self) -> lane::Capacity {
        self.lanes
    }

    pub const fn retained(&self) -> Config {
        self.retained
    }
}
