use crate::runtime::brand;

use std::{mem, time};

use crate::{conn, stream};
use conn::life::{datagram, status};
use conn::output;
use conn::stream::access;
use conn::wire::ingress;
use output::{recovery, transmit};
use path::Path;

mod app;
pub(crate) mod events;
mod life;
pub mod path;
mod routing;
mod security;
mod temporal;
mod turn;

pub use app::App;
pub use life::Life;
pub(crate) use routing::Routing;
pub use security::Security;
pub use temporal::Temporal;
pub use turn::Turn;

/// Fresh mutable auth for one connection.
/// A capability borrows the scope and cannot escape its callback:
///
/// The scope itself is likewise generative and cannot be retained:
#[repr(transparent)]
pub struct Access<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool> {
    machine: &'conn mut conn::Machine<'d, DOMAIN, B>,
    brand: brand::Token<'conn>,
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool>
    Access<'conn, 'd, DOMAIN, B, RECONCILE>
{
    pub(crate) fn new(
        machine: &'conn mut conn::Machine<'d, DOMAIN, B>,
        brand: brand::Token<'conn>,
    ) -> Self {
        Self { machine, brand }
    }

    pub(crate) const fn brand(&self) -> brand::Token<'conn> {
        self.brand
    }

    pub(crate) fn reborrow<const TRACKED: bool>(&mut self) -> Access<'_, 'd, DOMAIN, B, TRACKED> {
        Access::new(self.machine, self.brand.reborrow())
    }

    pub fn output(&mut self) -> transmit::Emission<'_, 'd, DOMAIN, B, RECONCILE> {
        self.machine.record::<RECONCILE>(conn::Effects::TRANSMIT);
        transmit::Emission::new(self.machine)
    }

    pub fn recovery(&mut self) -> recovery::Progress<'_, 'd, DOMAIN, B> {
        self.machine.record::<RECONCILE>(conn::Effects::RECOVERY);
        recovery::Progress::new(self.machine)
    }

    pub fn view(&self) -> status::View<'_, 'd, DOMAIN, B> {
        status::View::new(self.machine)
    }

    pub fn streams(&mut self) -> access::Streams<'_, 'conn, 'd, DOMAIN, B, RECONCILE> {
        access::Streams::new(self.machine, self.brand)
    }

    pub fn datagrams(&mut self) -> datagram::Datagrams<'_, 'd, DOMAIN, B, RECONCILE> {
        datagram::Datagrams::new(self.machine)
    }

    pub fn path(&mut self) -> Path<'_, 'd, DOMAIN, B, RECONCILE> {
        Path::new(self.machine)
    }

    pub fn security(&mut self) -> Security<'_, 'd, DOMAIN, B, RECONCILE> {
        Security::new(self.machine)
    }

    pub fn lifecycle(&mut self) -> Life<'_, 'd, DOMAIN, B, RECONCILE> {
        Life::new(self.machine)
    }

    pub fn application(&mut self) -> App<'_, 'd, DOMAIN, B, RECONCILE> {
        App::new(self.machine)
    }

    pub(crate) fn routing(&mut self) -> Routing<'_, 'd, DOMAIN, B> {
        Routing::new(self.machine)
    }

    pub(crate) fn events(&mut self) -> events::Events<'_, 'd, DOMAIN, B> {
        events::Events::new(self.machine)
    }

    pub(crate) fn release<E: stream::release::Sink>(&mut self, proof: &mut E) {
        self.machine
            .streams
            .release_all(stream::release::Cause::Closed, proof);
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv> Access<'_, 'd, DOMAIN, B, false> {
    pub fn input<'access>(
        &'access mut self,
        work: &'access mut conn::Workspace,
    ) -> ingress::Input<'access, 'd, DOMAIN, B, false> {
        ingress::Input::new(self.machine, work)
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv> Access<'_, 'd, DOMAIN, B, true> {
    pub(crate) fn input<'access>(
        &'access mut self,
        work: &'access mut conn::Workspace,
    ) -> ingress::Input<'access, 'd, DOMAIN, B, true> {
        ingress::Input::new(self.machine, work)
    }
}

const _: () = {
    use conn::wire::path;

    type Machine = conn::Machine<'static, 0, Vec<u8>>;

    assert!(
        mem::size_of::<Access<'static, 'static, 0, Vec<u8>, false>>()
            == mem::size_of::<&mut Machine>()
    );
    assert!(
        mem::align_of::<Access<'static, 'static, 0, Vec<u8>, false>>()
            == mem::align_of::<&mut Machine>()
    );
    assert!(!mem::needs_drop::<
        Access<'static, 'static, 0, Vec<u8>, false>,
    >());
    assert!(
        mem::size_of::<Access<'static, 'static, 0, Vec<u8>, true>>()
            == mem::size_of::<&mut Machine>()
    );
    assert!(
        mem::size_of::<Turn<'static, 'static, 0, Vec<u8>>>()
            == mem::size_of::<(&mut Machine, time::Instant)>()
    );
    assert!(
        mem::size_of::<Temporal<'static, 'static, 'static, 0, Vec<u8>>>()
            == mem::size_of::<Turn<'static, 'static, 0, Vec<u8>>>()
    );
    assert!(!mem::needs_drop::<
        Turn<'static, 'static, 0, Vec<u8>>,
    >());
    assert!(!mem::needs_drop::<
        Temporal<'static, 'static, 'static, 0, Vec<u8>>,
    >());
    assert!(mem::size_of::<Security<'static, 'static, 0>>() == mem::size_of::<&mut Machine>());
    assert!(
        mem::size_of::<Security<'static, 'static, 0, Vec<u8>, true, time::Instant>>(
        ) == mem::size_of::<(&mut Machine, time::Instant)>()
    );
    assert!(
        mem::size_of::<ingress::Input<'static, 'static, 0, Vec<u8>>>()
            == mem::size_of::<(
                &mut conn::Machine<'static, 0, Vec<u8>>,
                &mut conn::Workspace,
                Option<path::LocalCidKey>,
            )>()
    );
    assert!(mem::size_of::<Path<'static, 'static, 0>>() == mem::size_of::<&mut Machine>());
    assert!(
        mem::size_of::<Life<'static, 'static, 0, Vec<u8>, false>>()
            == mem::size_of::<&mut Machine>()
    );
    assert!(
        mem::size_of::<
            access::Streams<'static, 'static, 'static, 0, Vec<u8>, false>,
        >() == mem::size_of::<&mut Machine>()
    );
    assert!(mem::size_of::<datagram::Datagrams<'static, 'static, 0>>() == mem::size_of::<&mut Machine>());
    assert!(mem::size_of::<transmit::Emission<'static, 'static, 0>>() == mem::size_of::<&mut Machine>());
};
