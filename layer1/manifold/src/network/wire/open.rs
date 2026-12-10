use dope_core::driver::{route::Identity, schedule::maint};
use std::ops::ControlFlow;

use crate::network::wire::{self, failure};

/// Exact open error selected by the wire's failure class.
#[repr(transparent)]
pub struct Error<'d, W: wire::Spec + 'd>(
    <W::OpenFailure as failure::Class<W, failure::Open>>::Error<'d>,
);

impl<'d, W: wire::Spec + 'd> Error<'d, W> {
    pub const fn from_cause(
        cause: <W::OpenFailure as failure::Class<W, failure::Open>>::Error<'d>,
    ) -> Self {
        Self(cause)
    }

    pub const fn cause(&self) -> &<W::OpenFailure as failure::Class<W, failure::Open>>::Error<'d> {
        &self.0
    }

    pub fn into_cause(self) -> <W::OpenFailure as failure::Class<W, failure::Open>>::Error<'d> {
        self.0
    }
}

impl<'d, W> Error<'d, W>
where
    W: wire::Spec<OpenFailure = failure::Never> + 'd,
{
    /// Eliminates the uninhabited failure selected by `Never`.
    pub fn eliminate<T>(self) -> T {
        match self.0 {}
    }
}

type Opened<'w, W, ID> = (
    <W as wire::Spec>::Connection<'w, ID>,
    <W as wire::Spec>::SendStorage<'w>,
);

/// State that opens one connection for its exact wire route.
pub trait Runtime<'w, 'd: 'w, W: wire::Spec + 'w, ID: Identity + 'w> {
    fn is_ready(&self) -> bool {
        false
    }

    fn retry_ready(&mut self, _: maint::Work<'_, 'd>) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    fn try_open(&mut self) -> Result<Option<Opened<'w, W, ID>>, Error<'w, W>>;

    fn retry(&mut self, wire: W::Connection<'w, ID>, send: W::SendStorage<'w>) {
        drop((wire, send));
    }
}
