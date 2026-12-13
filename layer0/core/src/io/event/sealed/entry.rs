use dope_sys::io::reactor::{complete::flags::Flow, event::kind};
use o3::{
    buffer::storage::provided::{native, native::timer::Clock, view::LengthError},
    mem::slot,
};

use crate::{
    Errno, Pool,
    driver::{Shared, retained::flight::Complete, route::Erased, schedule::ready},
    io::{
        Received,
        event::{Dispatch, Item, Kind, Stop},
    },
};

type Pending<'d> = native::raw::Pending<'d, Clock<(Pool, Shared), ready::Stored>, u32>;

#[repr(C)]
pub struct Entry<'d, K: kind::Flight, V> {
    target: Erased<'d, K>,
    value: V,
}

impl<'d, K: kind::Flight, V> Entry<'d, K, V> {
    pub const fn token(&self) -> Erased<'d, K> {
        self.target
    }

    pub const fn outcome(&self) -> &V {
        &self.value
    }

    pub fn into_parts(self) -> (Erased<'d, K>, V) {
        (self.target, self.value)
    }
}

impl<'d, K: kind::Flight> Entry<'d, K, ()> {
    pub(crate) fn new(flight: Complete<'d>, proof: kind::Witness<K>, flow: Flow) -> Self {
        Self {
            target: flight.settle(proof, flow),
            value: (),
        }
    }

    pub(crate) fn with_value<V>(self, value: V) -> Entry<'d, K, V> {
        Entry {
            target: self.target,
            value,
        }
    }
}

impl<'d, K: kind::Flight, V> Entry<'d, K, Item<V>> {
    pub const fn flow(&self) -> Flow {
        self.value.flow
    }

    pub const fn data(&self) -> &V {
        &self.value.value
    }

    pub fn into_batch(self) -> (Erased<'d, K>, Flow, V) {
        (self.target, self.value.flow, self.value.value)
    }

    pub fn consume<'event>(
        owner: slot::Occupied<'event, Self>,
    ) -> (Erased<'d, K>, Flow, slot::Occupied<'event, V>) {
        let (entry, vacant) = owner.take();
        let (target, flow, value) = entry.into_batch();
        let item = vacant.after::<Erased<'d, K>, Item<V>>();
        (target, flow, item.after::<Flow, V>().insert(value))
    }
}

impl<'d, K: kind::Flight, V, E: Copy> Entry<'d, K, Result<V, E>> {
    pub fn consume<'event>(
        owner: slot::Occupied<'event, Self>,
    ) -> (Erased<'d, K>, Result<slot::Occupied<'event, V>, E>) {
        let (entry, vacant) = owner.take();
        let result = vacant.after::<Erased<'d, K>, Result<V, E>>();
        (entry.target, result.insert(entry.value).into_result())
    }
}

impl<'d, V, E: Copy> Entry<'d, kind::Accept, Item<Result<V, E>>> {
    pub fn accepted<'event>(
        owner: slot::Occupied<'event, Self>,
    ) -> (
        Erased<'d, kind::Accept>,
        Flow,
        Result<slot::Occupied<'event, V>, E>,
    ) {
        let (target, flow, value) = Self::consume(owner);
        (target, flow, value.into_result())
    }
}

impl<'d> Entry<'d, kind::Recv, Item<Stop<false>>> {
    pub fn terminal<'event>(
        self,
        error: Errno,
        output: slot::Vacant<'event, Kind<'d>>,
    ) -> Dispatch<'event, 'd> {
        let route = self.target.route();
        let event = if error.is_canceled() {
            output.insert(Kind::RecvCancelled(self))
        } else {
            output.insert(Kind::RecvFailed(Entry {
                target: self.target,
                value: Item::new(self.flow(), error),
            }))
        };
        Dispatch { event, route }
    }
}

impl<'d> Entry<'d, kind::Recv, Item<Received<'d>>> {
    pub(crate) fn received<'event>(
        flight: Complete<'d>,
        proof: kind::Witness<kind::Recv>,
        flow: Flow,
        buffer: Pending<'d>,
        output: slot::Vacant<'event, Kind<'d>>,
    ) -> Result<slot::Occupied<'event, Kind<'d>>, (Complete<'d>, Pending<'d>, LengthError)> {
        let bytes = match buffer.publish() {
            Ok(value) => value,
            Err((buffer, cause)) => return Err((flight, buffer, cause)),
        };
        let entry = Entry::new(flight, proof, flow);
        Ok(output.insert(Kind::RecvData(entry.with_value(Item::new(flow, bytes)))))
    }
}
