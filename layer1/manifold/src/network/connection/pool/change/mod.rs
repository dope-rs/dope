pub mod close;
pub(crate) mod raw;

use dope_core::driver::route::Identity;

use crate::network::wire::{self, domain};

/// Initializes one exact wire runtime from its binding kind.
pub trait Prepare<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w>: Sized
where
    'd: 'w,
{
    fn try_runtime(
        self,
        limits: domain::Limits,
    ) -> Result<W::Runtime<'w, 'd, ID>, dope_net::Resource>;
}

impl<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w> Prepare<'w, 'd, ID, W>
    for domain::Endpoint<'w, W, ID>
where
    W::Bootstrap: domain::Bootstrap<W>,
{
    fn try_runtime(
        self,
        limits: domain::Limits,
    ) -> Result<W::Runtime<'w, 'd, ID>, dope_net::Resource> {
        self.try_init(limits)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w> Prepare<'w, 'd, ID, W>
    for domain::Local<W::Runtime<'w, 'd, ID>, W>
{
    fn try_runtime(self, _: domain::Limits) -> Result<W::Runtime<'w, 'd, ID>, dope_net::Resource> {
        Ok(self.runtime)
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w, W> Prepare<'w, 'd, ID, W> for W
where
    W: wire::Spec<Runtime<'w, 'd, ID> = W> + 'w,
{
    fn try_runtime(self, _: domain::Limits) -> Result<W::Runtime<'w, 'd, ID>, dope_net::Resource> {
        Ok(self)
    }
}
