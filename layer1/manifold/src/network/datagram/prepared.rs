use std::{net, num::NonZero};
use {
    dope_core::dope_sys::io::reactor::event::kind::{Recv, Send},
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{self, Identity, lease, table},
        storage::Resident,
    },
    io::socket::{Config, Reuse, install::Install},
};
use o3::buffer::{self, pool, resident::Budget};

use crate::{
    app::creation,
    network::datagram::{
        self, Source, packet,
        send::{self, flights, pending},
        socket,
    },
};

/// Driver-bound resources awaiting their one socket binding.
#[must_use = "prepared datagram resources must be consumed by one socket"]
pub struct Prepared<
    'd,
    ID: Identity,
    B: buffer::raw::Source = pool::Cursor,
    M: send::Mode = send::Plain,
> {
    pub(in crate::network::datagram) pending: pending::Pending<'d, ID, B, M>,
    pub(in crate::network::datagram) capacity: table::Capacity,
    pub(in crate::network::datagram) bytes: NonZero<usize>,
    pub(in crate::network::datagram) space:
        route::Space<'d, <ID as route::Materialize<Send>>::With>,
    pub(in crate::network::datagram) flights: flight::Need<
        (
            <ID as route::Materialize<Recv>>::With,
            <ID as route::Materialize<Send>>::With,
        ),
        2,
        flights::Backing<'d, B, M>,
    >,
    pub(in crate::network::datagram) retention: packet::Retainer<'d>,
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Prepared<'d, ID, B, M> {
    pub fn bind(
        self,
        addr: net::SocketAddr,
        driver: &mut driver::Local<'d>,
    ) -> Result<socket::raw::State<'d, ID, B, M>, creation::Error> {
        self.open(Source::Bind(addr), driver)
    }

    pub fn open<'g: 'd>(
        self,
        source: Source<'g>,
        driver: &mut driver::Local<'d>,
    ) -> Result<socket::raw::State<'d, ID, B, M>, creation::Error> {
        let mut route = lease::Owner::try_reserve(driver).map_err(creation::Error::Route)?;
        let bound = match source {
            Source::Bind(addr) => Install::bind_udp(
                route.driver(),
                addr,
                Config::for_datagram((addr.port() != 0).then_some(Reuse::Port)),
            ),
            Source::Adopt(lease) => Install::adopt_routed(route.driver(), lease),
        };
        let (fixed_fd, addr) = bound
            .map_err(dope_net::BindingError::Bootstrap)
            .map_err(creation::Error::Binding)?;
        let target = fixed_fd
            .driver()
            .targets()
            .bind(datagram::RECV_ARM_TAG, Epoch::INITIAL);
        let claim = route.into_claim();
        let floor = claim.next_epoch();
        let binding = claim.store(fixed_fd);
        let flights = driver
            .storage()
            .try_flights(self.flights)
            .map_err(creation::Error::Allocation)?;
        let (recv, send) = flights.split();
        let receive = socket::Receive::new(target, &binding);
        Ok(socket::raw::State {
            receive,
            retention: self.retention,
            recv_flights: recv,
            sender: socket::Sender::new(
                self.pending,
                self.capacity,
                self.bytes,
                self.space,
                send,
                floor,
            ),
            binding,
            bound_addr: addr,
            priority: socket::Step::Application,
        })
    }

    pub(in crate::network::datagram) fn budget(
        bytes: usize,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<Budget<'d>>, creation::Error> {
        if bytes == 0 {
            return Ok(None);
        }
        Ok(Some(
            driver
                .storage()
                .budget(Resident::bytes(bytes))
                .map_err(creation::Error::Resident)?,
        ))
    }
}
