use crate::network::conn::oneshot;
use dope_core::{
    driver::{
        self,
        route::{Identity, indices},
        schedule::ready,
    },
    io::socket,
};
use dope_net::link::egress::data;

use crate::{
    app::creation,
    client::side::{
        self,
        mode::{Mode, Transport},
        registry,
    },
};

pub trait Startup<'d, ID: Identity + 'd>: Mode<'d, ID> + Sized {
    fn prepare<P>(
        self,
        caps: side::Capacities,
        driver: &mut driver::Local<'d>,
    ) -> Result<(Self, Self::Transport<P>, side::Capacities), creation::Error>
    where
        P: socket::Prepared;

    fn start(self, target: ready::Target<'d>) -> Self;
}

impl<'d, ID: Identity + 'd> Startup<'d, ID> for side::Disabled {
    fn prepare<P>(
        self,
        caps: side::Capacities,
        _: &mut driver::Local<'d>,
    ) -> Result<(Self, Self::Transport<P>, side::Capacities), creation::Error>
    where
        P: socket::Prepared,
    {
        Ok((self, (), side::Capacities::standard(caps.primary())))
    }

    fn start(self, _: ready::Target<'d>) -> Self {
        self
    }
}

impl<'d, ID: Identity + 'd, I> Startup<'d, ID> for side::Enabled<&registry::Table<'d, I, ID>>
where
    I: data::StableOwner<'d> + 'd,
{
    fn prepare<P>(
        self,
        caps: side::Capacities,
        driver: &mut driver::Local<'d>,
    ) -> Result<(Self, Self::Transport<P>, side::Capacities), creation::Error>
    where
        P: socket::Prepared,
    {
        let capacity = caps.primary();
        let io =
            oneshot::raw::Pool::prepare(indices::Edge::from(capacity), capacity.into(), driver)?;
        Ok((self, Transport::new(io), caps))
    }

    fn start(self, target: ready::Target<'d>) -> Self {
        self.registry.start(target);
        self
    }
}
