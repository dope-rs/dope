use crate::core::driver::route::table::conn::Capacity;
use crate::core::driver::settings;
use crate::core::driver::settings::claim::Claim;
use crate::core::driver::settings::claim::Needs;
use crate::core::driver::settings::demands;
use crate::core::driver::settings::errors;
use crate::core::driver::storage;
use crate::net::port;
use crate::net::port::table::Table;
use crate::net::read;
use crate::net::server;
use crate::wait;
use dope::core::driver::route::Identity;
use dope::manifold::network::wire;
use o3::alloc;
use o3::depot::queue::indexed::fifo;

pub struct Plan(port::Plan);

impl settings::Resource for Plan {
    type Domains = ();

    fn include_in(&self, needs: Needs) -> Result<Needs, errors::Claim> {
        let accept = demands::Accept::from(self.0.connections());
        needs.include(Claim::new(settings::Routes::EMPTY).files(demands::Files::accept(accept)))
    }
}

impl Plan {
    pub fn new(capacity: Capacity) -> Self {
        Self(port::Plan::new(capacity))
    }

    pub fn with_receive(self, receive: read::Config) -> Result<Self, read::Capacity> {
        self.0.with_receive(receive).map(Self)
    }

    pub fn try_build<'w, 'd: 'w, W: wire::Spec + 'w, ID: Identity>(
        &self,
        ctx: storage::Context<'_, 'd>,
    ) -> Result<server::ListenerPort<'w, 'd, W, ID>, alloc::Error> {
        let cap = self.0.connections();
        let waits = wait::Queue::for_conns(ctx.driver(), cap);
        Ok(server::ListenerPort {
            connections: Table::try_new(self.0, ctx.region())?,
            accepts: fifo::raw::Store::try_count(cap.entries())?,
            waiters: waits,
        })
    }
}
