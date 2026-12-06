use std::{marker::PhantomData, net, num, ptr::NonNull};

mod selected;
pub(crate) use selected::Selected;

use dope::manifold::service;

use o3::depot::{array, array::copy};

use crate::{config, storage::queries::index};

#[derive(Clone, Copy)]
struct Row {
    address: net::SocketAddr,
    index: index::Server,
    /// Signed row displacement to the successor in this immutable cycle.
    next: i8,
}

/// A nonempty immutable cycle constructed from one validated server list.
#[derive(Clone, Copy)]
pub(crate) struct Configured {
    rows: copy::Vec<Row, { config::MAX_SERVERS }>,
}

impl Configured {
    pub(crate) fn iter(&self) -> impl Iterator<Item = (index::Server, net::SocketAddr)> + '_ {
        self.rows.iter().map(|row| (row.index, row.address))
    }

    pub(crate) fn endpoints(
        &self,
    ) -> array::Vec<service::Endpoint<index::Server, net::SocketAddr>, { config::MAX_SERVERS }>
    {
        let mut values = array::Vec::new();
        values.map_from(&self.rows, |row| {
            service::Endpoint::new(row.index, row.address)
        });
        values
    }

    pub(in crate::config) fn try_new(servers: config::Servers) -> Result<Self, config::Error> {
        let count = num::NonZero::new(servers.len() as u8).ok_or(config::Error::NoServers)?;
        let mut rows = copy::Vec::new();
        rows.map_from(&servers.values, |slot, address| Row {
            address: *address,
            next: if slot.index() + 1 == usize::from(count.get()) {
                -(slot.index() as i8)
            } else {
                1
            },
            index: index::Server::from(slot),
        });
        Ok(Self { rows })
    }

    pub(crate) fn first(&self) -> Selected<'_> {
        Selected {
            row: NonNull::from_ref(&*self.rows).cast(),
            cycle: PhantomData,
        }
    }
}
