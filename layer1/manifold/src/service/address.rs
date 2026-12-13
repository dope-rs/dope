use std::{
    marker::PhantomData,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use o3::depot::{Bounds, array::copy};

use crate::service::{Endpoint, Published, Revision};

/// First-seen addresses. The input type preserves the address family through a disjoint join.
#[derive(Debug)]
pub struct Set<F, const N: usize> {
    values: copy::Vec<IpAddr, N>,
    family: PhantomData<fn(F) -> F>,
}

impl<F: Into<IpAddr>, const N: usize> Set<F, N> {
    pub fn try_insert(&mut self, address: F) -> Result<(), Bounds> {
        let address = address.into();
        if !self.values.contains(&address) {
            self.values
                .vacancy()
                .ok_or(Bounds {
                    index: N + 1,
                    capacity: N,
                })?
                .insert(address);
        }
        Ok(())
    }

    pub fn as_slice(&self) -> &[IpAddr] {
        &self.values
    }
}

impl<F, const N: usize> Default for Set<F, N> {
    fn default() -> Self {
        Self {
            values: copy::Vec::new(),
            family: PhantomData,
        }
    }
}

impl<const N: usize> Set<IpAddr, N> {
    pub fn try_join(
        four: Option<&Set<Ipv4Addr, N>>,
        six: Option<&Set<Ipv6Addr, N>>,
    ) -> Result<Self, Bounds> {
        let tail = six.map(|set| &set.values);
        let values = match (four, tail) {
            (Some(set), tail) => set.values.try_concat(tail)?,
            (None, Some(set)) => set.try_concat(None)?,
            (None, None) => copy::Vec::new(),
        };
        Ok(Self {
            values,
            family: PhantomData,
        })
    }
    pub fn bind<'out>(
        &self,
        slot: &'out mut Option<Published<SocketAddr, SocketAddr, N, true>>,
        revision: Revision,
        port: u16,
    ) -> &'out mut Published<SocketAddr, SocketAddr, N, true> {
        let snapshot = slot.insert(Published::empty(revision));
        let mut fill = snapshot.0.endpoints.map_from(&self.values);
        while let Some((ip, out)) = fill.row() {
            let address = SocketAddr::new(*ip, port);
            out.insert(Endpoint::new(address, address));
        }
        snapshot
    }
}
