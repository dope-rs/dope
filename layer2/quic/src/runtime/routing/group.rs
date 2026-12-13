use std::{net, os::fd};

use dope::core::io::datagram;
use dope_sys::io::socket::route::selector::PrefixPlan;
use o3::mem::slot;

use crate::runtime::routing::{
    Binding, Classic, Count, Direct, PREFIX, Placement, Plain, Routed, Shard, Spread, Steering,
    Strategy, lb,
};

pub struct Group<P = Spread, E = Plain> {
    native: datagram::Group,
    prefix: Option<PrefixPlan>,
    place: P,
    code: E,
}

impl<P: Placement, E: Strategy> Group<P, E> {
    pub fn bind(
        addr: net::SocketAddr,
        count: Count,
        steering: impl Steering<Place = P, Code = E>,
    ) -> Result<Self, datagram::Error>
    where
        E: Default,
    {
        let (place, mode) = steering.setup(count);
        Self::install(addr, mode, None, place, E::default())
    }

    fn install(
        addr: net::SocketAddr,
        mode: impl datagram::Steering,
        prefix: Option<PrefixPlan>,
        place: P,
        code: E,
    ) -> Result<Self, datagram::Error> {
        Ok(Self {
            native: datagram::Group::bind::<true>(addr, mode)?,
            prefix,
            place,
            code,
        })
    }

    pub fn bindings<'g>(
        self,
        slot: slot::Vacant<'g, datagram::Group, (), slot::Tagged>,
    ) -> impl ExactSizeIterator<Item = Binding<'g, P, E>> {
        let entries = slot.insert(self.native).into_mut().entries();
        entries.map(move |(index, socket)| {
            let shard = Shard::from(index);
            Binding {
                socket,
                route: Routed {
                    shard,
                    prefix: self.prefix,
                    place: self.place.seed(shard),
                    code: self.code.clone(),
                },
            }
        })
    }
}

impl Group<Direct, Classic> {
    pub fn bind_bpf(addr: net::SocketAddr, count: Count) -> Result<Self, datagram::Error> {
        let plan = count.plan().with_prefix(PREFIX);
        Self::install(addr, plan, plan.prefix(), Direct, Classic)
    }
}

impl Group<Direct, lb::Key> {
    pub fn bind_lb(
        addr: net::SocketAddr,
        count: Count,
        key: lb::Key,
    ) -> Result<Self, datagram::Error> {
        Self::install(addr, count.0, None, Direct, key)
    }

    pub fn bind_relay(
        addr: net::SocketAddr,
        count: Count,
        key: lb::Key,
    ) -> Result<Self, datagram::Error> {
        Self::install(addr, count.0, Some(PREFIX), Direct, key)
    }

    pub fn sockets(&self) -> impl ExactSizeIterator<Item = fd::BorrowedFd<'_>> {
        self.native.sockets()
    }

    pub const fn local_addr(&self) -> net::SocketAddr {
        self.native.local_addr()
    }

    pub const fn key(&self) -> &lb::Key {
        &self.code
    }
}
