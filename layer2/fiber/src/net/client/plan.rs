use crate::core::driver::route::table::conn::Capacity;
use crate::core::driver::settings;
use crate::core::driver::settings::claim::Claim;
use crate::core::driver::settings::claim::Needs;
use crate::core::driver::settings::demands;
use crate::core::driver::settings::errors;
use crate::core::driver::storage;
use crate::manifold::app::creation;
use crate::manifold::client::attempt::queue::mailbox;
use crate::net::client;
use crate::net::port;
use crate::net::port::table::Table;
use crate::net::read;
use dope::core::driver::route::Identity;
use dope::core::driver::route::KeyTag;
use dope::manifold::network::wire;
use dope::manifold::network::wire::domain;
use dope::net;
use std::marker;
pub struct Plan<T: net::Transport, W: wire::Spec, ID: Identity = KeyTag<0>> {
    layout: port::Plan,
    domain: domain::Owner<W, ID>,
    _kind: marker::PhantomData<fn() -> T>,
}

impl<T: net::Transport, W: wire::Spec, ID: Identity> Plan<T, W, ID> {
    pub fn new(capacity: Capacity, storage: W::Storage<ID>) -> Self {
        Self::finish(port::Plan::new(capacity), domain::Owner::new(storage))
    }

    pub fn try_new(capacity: Capacity) -> Result<Self, creation::Error>
    where
        W::Bootstrap: domain::Allocate<W>,
    {
        let domain = domain::Owner::try_new(capacity)?;
        Ok(Self::finish(port::Plan::new(capacity), domain))
    }

    pub fn wire_domain(&self) -> &domain::Owner<W, ID> {
        &self.domain
    }

    pub fn with_receive(mut self, receive: read::Config) -> Result<Self, read::Capacity> {
        self.layout = self.layout.with_receive(receive)?;
        Ok(self)
    }

    pub fn try_build<'w, 'd: 'w>(
        &self,
        ctx: storage::Context<'_, 'd>,
    ) -> Result<client::Port<'w, 'd, T, W, ID>, creation::Error> {
        let slots = self.layout.count();
        let conns = Table::try_new(self.layout, false, ctx.region())
            .map_err(creation::Error::Allocation)?;
        let pending = mailbox::Domain::try_new(slots)?;
        Ok(client::Port { conns, pending })
    }

    fn finish(layout: port::Plan, domain: domain::Owner<W, ID>) -> Self {
        Self {
            layout,
            domain,
            _kind: marker::PhantomData,
        }
    }
}

impl<T: net::Transport, W: wire::Spec, ID: Identity> settings::Resource for Plan<T, W, ID> {
    type Domains = ();

    fn include_in(&self, needs: Needs) -> Result<Needs, errors::Claim> {
        let outbound = demands::Outbound::scale::<1>(self.layout.connections());
        needs.include(
            Claim::new(settings::Routes::singleton::<ID>())
                .files(demands::Files::only_out(outbound)),
        )
    }
}
