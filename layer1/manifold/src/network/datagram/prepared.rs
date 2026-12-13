use std::num::NonZero;
use {
    dope_core::dope_sys::io::reactor::event::kind::{Recv, Send},
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{self, Identity, lease, table},
    },
    io::socket::{Config, Reuse, install::Install},
};
use o3::buffer::{self, pool};

use crate::{
    app::creation,
    network::datagram::{
        self, Flight, Source, Tag, packet,
        send::{self, pending},
        socket,
    },
};

type Routes<ID> = (Tag<ID, Recv>, Tag<ID, Send>);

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
    pub(in crate::network::datagram) space: route::Space<'d, Tag<ID, Send>>,
    pub(in crate::network::datagram) flights: flight::Need<Routes<ID>, 2, Flight<'d, B, M>>,
    pub(in crate::network::datagram) retention: packet::Retainer<'d, ID::Path>,
    pub(in crate::network::datagram) route: lease::Claim<'d, ID>,
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Prepared<'d, ID, B, M> {
    pub fn bind<'g: 'd, const UNFRAGMENTED: bool>(
        self,
        source: impl Into<Source<'g>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<socket::State<'d, ID, B, M>, creation::Error> {
        let bound = match source.into() {
            Source::Bind(addr) => Install::bind_udp(
                driver,
                addr,
                Config::<UNFRAGMENTED>::for_datagram((addr.port() != 0).then_some(Reuse::Port)),
            ),
            Source::Adopt(lease) => Install::adopt_routed(driver, lease),
        };
        let (binding, addr) = bound
            .map_err(dope_net::BindingError::Bootstrap)
            .map_err(creation::Error::Binding)?;
        let target = binding
            .driver()
            .targets()
            .bind(datagram::RECV_ARM_TAG, Epoch::INITIAL);
        let flights = driver
            .storage()
            .try_flights(self.flights)
            .map_err(creation::Error::Allocation)?;
        let (recv, send) = flights.split();
        let receive = socket::Receive::new(target, &binding);
        Ok(socket::State {
            receive,
            retention: self.retention,
            recv_flights: recv,
            sender: socket::Sender::new(
                self.pending,
                self.capacity,
                self.bytes,
                self.space,
                send,
                self.route.into_seed().split().1,
            ),
            binding,
            bound_addr: addr,
            priority: socket::Step::Application,
        })
    }
}
