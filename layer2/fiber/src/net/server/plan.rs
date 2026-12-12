use crate::core::driver::route::table::conn::Capacity;
use crate::core::driver::settings;
use crate::core::driver::settings::claim::Claim;
use crate::core::driver::settings::claim::Needs;
use crate::core::driver::settings::demands;
use crate::core::driver::settings::errors;
use crate::core::driver::storage;
use crate::manifold::app::creation;
use crate::net::port;
use crate::net::port::table::Table;
use crate::net::read;
use crate::net::server;
use crate::wait;
use dope::core::driver::route::Identity;
use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire;
use dope::manifold::network::wire::domain;
use o3::alloc;
use o3::depot::queue::indexed::fifo::store;
pub struct Plan<W: wire::Spec, ID: Identity = KeyTag<0>> {
    layout: port::Plan,
    domain: domain::Owner<W, ID>,
}

impl<W: wire::Spec, ID: Identity> settings::Resource for Plan<W, ID> {
    type Domains = ();

    fn include_in(&self, needs: Needs) -> Result<Needs, errors::Claim> {
        let accept = demands::Accept::from(self.layout.connections());
        needs.include(Claim::new(settings::Routes::EMPTY).files(demands::Files::accept(accept)))
    }
}

impl<W: wire::Spec, ID: Identity> Plan<W, ID> {
    pub fn new(cap: Capacity, storage: W::Storage<ID>) -> Self {
        let layout = port::Plan::new(cap);
        Self {
            layout,
            domain: domain::Owner::new(storage),
        }
    }

    pub fn try_new(cap: Capacity) -> Result<Self, creation::Error>
    where
        W::Bootstrap: domain::Allocate<W>,
    {
        let layout = port::Plan::new(cap);
        let domain = domain::Owner::<W, ID>::try_new(layout.connections())?;
        Ok(Self { layout, domain })
    }

    pub fn wire_domain(&self) -> &domain::Owner<W, ID> {
        &self.domain
    }

    pub fn with_receive(mut self, receive: read::Config) -> Result<Self, read::Capacity> {
        self.layout = self.layout.with_receive(receive)?;
        Ok(self)
    }

    /// Borrows this wire owner for the port's entire lifetime.
    pub fn try_build<'w, 'd: 'w>(
        &'w self,
        ctx: storage::Context<'_, 'd>,
    ) -> Result<server::ListenerPort<'w, 'd, W, ID>, alloc::Error> {
        let cap = self.layout.connections();
        let waits = wait::Queue::for_conns(ctx.driver(), cap);
        Ok(server::ListenerPort {
            connections: Table::try_new(self.layout, true, ctx.region())?,
            accepts: store::Store::try_new(cap.entries().get())?,
            waiters: waits,
        })
    }
}
