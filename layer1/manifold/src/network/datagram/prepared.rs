use std::net;

use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{
            self, Identity,
            kind::{Recv, Send},
            lease,
        },
        storage::Resident,
    },
    io::{
        datagram::Lease,
        socket::{self, install::Install},
    },
};
use o3::buffer::{self, pool, resident::Budget};

use crate::{
    app::creation,
    network::datagram::{
        self, packet, send,
        socket::{receive, sender},
    },
};

pub enum Source<'g> {
    Bind(net::SocketAddr),
    Adopt(Lease<'g>),
}

/// Driver-bound resources awaiting their one socket binding.
#[must_use = "prepared datagram resources must be consumed by one socket"]
pub struct Prepared<
    'd,
    ID: Identity,
    B: buffer::raw::Source = pool::Cursor,
    M: send::Mode = send::Plain,
> {
    pub(in crate::network::datagram) sender: sender::Sender<'d, ID, B, M, ()>,
    pub(in crate::network::datagram) flights: flight::Need<
        (
            <ID as route::Materialize<Recv>>::With,
            <ID as route::Materialize<Send>>::With,
        ),
        2,
        send::flights::Backing<'d, B, M>,
    >,
    pub(in crate::network::datagram) retention: packet::Retainer<'d>,
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Prepared<'d, ID, B, M> {
    pub fn bind(
        self,
        addr: net::SocketAddr,
        driver: &mut driver::Local<'d>,
    ) -> Result<datagram::Socket<'d, ID, B, M>, creation::Error> {
        self.open(Source::Bind(addr), driver)
    }

    pub fn open<'g: 'd>(
        self,
        source: Source<'g>,
        driver: &mut driver::Local<'d>,
    ) -> Result<datagram::Socket<'d, ID, B, M>, creation::Error> {
        let mut route = lease::Owner::try_reserve(driver).map_err(creation::Error::Route)?;
        let bound = match source {
            Source::Bind(addr) => Install::bind_udp(
                route.driver(),
                addr,
                socket::Config::for_datagram((addr.port() != 0).then_some(socket::Reuse::Port)),
            ),
            Source::Adopt(lease) => Install::adopt_routed(route.driver(), lease),
        };
        let (fixed_fd, bound_addr) = bound
            .map_err(dope_net::BindingError::Bootstrap)
            .map_err(creation::Error::Binding)?;
        let target = fixed_fd
            .driver()
            .targets()
            .bind(datagram::RECV_ARM_TAG, route::Epoch::INITIAL);
        let claim = route.into_claim();
        let floor = claim.next_generation();
        let binding = claim.store(fixed_fd);
        let flights = driver
            .storage()
            .try_flights(self.flights)
            .map_err(creation::Error::Allocation)?;
        let (recv, send) = flights.retained_pair();
        let receive = receive::Receive::new(target, &binding, self.retention);
        Ok(datagram::Socket {
            receive,
            recv_flights: recv,
            sender: self.sender.commit(send, floor),
            binding,
            bound_addr,
            priority: datagram::Step::Application,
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
