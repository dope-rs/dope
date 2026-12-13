use std::{marker, mem, ptr};

use dope_sys::{
    engine::{Inputs, admit},
    memory::Context as _,
};
use o3::{
    base::cell::region,
    buffer::storage::provided::{self, native, native::timer::Clock},
    depot::capacity,
};
use route::{kind::Class, table};

use crate::{
    Engine, Pool, Vacancy,
    driver::{
        retained::flight,
        schedule::{clock, clock::timer, ready, ready::node::owner, sequence},
    },
    io::fd::{access, handles},
};

/// Two seed words acquired from the selected operating-system backend.
#[repr(transparent)]
pub struct Seed([u64; 2]);

impl Seed {
    pub fn acquire() -> Result<Self, crate::Errno> {
        Self::try_acquire(crate::Backend)
    }

    pub fn try_acquire(inputs: impl Inputs) -> Result<Self, crate::Errno> {
        let mut bytes = mem::MaybeUninit::uninit();
        let [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p] = *inputs.fill::<16>(&mut bytes)?;
        Ok(Self([
            u64::from_ne_bytes([a, b, c, d, e, f, g, h]),
            u64::from_ne_bytes([i, j, k, l, m, n, o, p]),
        ]))
    }

    /// Applies the owning layer's key derivation without adding seed storage.
    pub fn map(&self, derive: impl FnOnce([u64; 2]) -> [u64; 2]) -> Self {
        Self(derive(self.0))
    }
}

impl TryFrom<()> for Seed {
    type Error = crate::Errno;

    fn try_from(_: ()) -> Result<Self, Self::Error> {
        Self::acquire()
    }
}

impl AsRef<[u64; 2]> for Seed {
    fn as_ref(&self) -> &[u64; 2] {
        &self.0
    }
}

pub mod life;
pub mod receive;
pub mod result;
pub mod retained;
pub mod route;
pub mod schedule;
pub mod settings;
pub mod storage;

use result::SubmitError;

type Context = Clock<(Pool, Shared), ready::Stored>;
type ReceiveArena = provided::raw::Arena<(), Context, native::raw::Ring>;
type ReceiveRoot<'d> = provided::raw::Root<'d, (), Context, native::raw::Ring>;
type Native<'d> = &'d mut Engine;

pub(crate) struct Shared {
    random_seed: Seed,
    schedule: schedule::State,
    receive: crate::Permits,
    sequence: sequence::Owner,
}

/// Keeps every derived capability in the exact driver lifetime that issued it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[repr(transparent)]
pub(crate) struct Invariant<'d>(crate::LocalMarker<&'d ()>);

#[must_use = "application binding must be consumed during startup"]
pub struct Binding<'d> {
    timer: timer::Timer<'d>,
    owners: owner::Capacity,
}

impl<'d> Binding<'d> {
    #[doc(hidden)]
    pub const fn new(timer: timer::Timer<'d>, owners: owner::Capacity) -> Self {
        Self { timer, owners }
    }

    pub const fn timer(&self) -> timer::Timer<'d> {
        self.timer
    }

    pub const fn owners(&self) -> owner::Capacity {
        self.owners
    }

    pub fn sequence(&self) -> sequence::Block<'d> {
        sequence::Block::new(self.timer.driver)
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Reference<'d> {
    shared: ReceiveRoot<'d>,
    pub(crate) brand: Invariant<'d>,
}

impl<'d> Reference<'d> {
    pub fn outbound_cap(self) -> capacity::Count {
        let arena = self.ready().arena();
        arena.descriptors().outbound_cap()
    }

    pub fn accept_cap(self) -> table::Capacity {
        let arena = self.ready().arena();
        arena.descriptors().accept_cap()
    }

    fn new(shared: ReceiveRoot<'d>, _: region::Identity<'d>) -> Self {
        Self {
            shared,
            brand: Invariant(marker::PhantomData),
        }
    }

    pub const fn ready(self) -> ready::Context<'d> {
        ready::Context::new(self)
    }

    pub const fn targets<Tag: route::Tag>(self) -> route::Space<'d, Tag> {
        route::Space {
            driver: route::Brand::new(self.brand),
        }
    }

    pub const fn scheduler(self) -> schedule::Context<'d> {
        schedule::Context::new(self)
    }

    /// Issues one identity without reserving a scheduler's local block.
    pub fn try_next_id(self) -> Result<sequence::Id<'d>, sequence::Exhausted> {
        let raw = self
            .shared
            .context()
            .state()
            .1
            .sequence
            .next()
            .ok_or(sequence::Exhausted)?;
        Ok(sequence::Id::new(self, raw))
    }

    pub fn clock(self) -> clock::Clock<'d, 'd> {
        self.scheduler().clock()
    }

    pub const fn timer(self) -> timer::Timer<'d> {
        timer::Timer::new(self)
    }

    pub(crate) fn exhausted(self) -> &'d crate::Permits {
        &self.shared.context().state().1.receive
    }

    pub(crate) fn layout(self) -> settings::Receive {
        self.shared.context().state().0.layout().into()
    }

    pub(crate) const fn descriptors(self) -> access::Access<'d> {
        access::Access::new(self)
    }

    #[doc(hidden)]
    pub fn is_same(self, other: Reference<'_>) -> bool {
        ptr::from_ref(self.shared.context()).addr() == ptr::from_ref(other.shared.context()).addr()
    }

    #[doc(hidden)]
    pub fn random_seed(self) -> &'d Seed {
        &self.shared.context().state().1.random_seed
    }

    pub fn has_deferred(&self) -> bool {
        self.shared.has_returned() || self.descriptors().retirement().has_pending()
    }

    pub(crate) fn owners(&self) -> ReceiveRoot<'d> {
        self.shared
    }
}

const _: () = {
    assert!(mem::size_of::<Reference<'_>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Reference<'_>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Invariant<'_>>() == 0);
    assert!(mem::align_of::<Invariant<'_>>() == 1);
    type Rejection = Result<crate::Reject, bool>;
    assert!(mem::size_of::<SubmitError>() == mem::size_of::<Rejection>());
    assert!(mem::align_of::<SubmitError>() == mem::align_of::<Rejection>());
    assert!(
        mem::size_of::<Result<flight::Flight<'static>, SubmitError>>()
            == if mem::size_of::<SubmitError>() > mem::size_of::<flight::Flight<'static>>() {
                mem::size_of::<SubmitError>()
            } else {
                mem::size_of::<(flight::Flight<'static>, u8)>()
            }
    );
    assert!(
        mem::align_of::<Result<flight::Flight<'static>, SubmitError>>()
            == mem::align_of::<flight::Flight<'static>>()
    );
};

/// Mutable driver-local authority owned by one generative scope.
pub struct Local<'d> {
    pub(crate) driver: Reference<'d>,
    pub(crate) backend: Native<'d>,
    pub(crate) retry: bool,
    pub(crate) flights: flight::Installed<'d>,
    pub(crate) region: crate::Regions<'d>,
}

pub struct Sender<'a, 'd> {
    backend: Native<'a>,
    retry: &'a mut bool,
    flights: &'a flight::Installed<'d>,
}

impl<'a, 'd> From<&'a mut Local<'d>> for Sender<'a, 'd> {
    fn from(local: &'a mut Local<'d>) -> Self {
        local.sender().1
    }
}

impl<'a, 'd> Sender<'a, 'd> {
    fn try_admit(self) -> Result<(Vacancy<'a>, &'a flight::Installed<'d>), result::SubmitError> {
        let native = self
            .backend
            .try_admit()
            .map_err(|full| result::SubmitError::from(full.retry(self.retry)))?;
        Ok((native, self.flights))
    }
}

impl<'d> Local<'d> {
    pub fn storage(&mut self) -> storage::Context<'_, 'd> {
        storage::Context::new(self)
    }

    pub fn sender(&mut self) -> (&mut region::Token<region::Identity<'d>>, Sender<'_, 'd>) {
        let sender = Sender {
            backend: self.backend,
            retry: &mut self.retry,
            flights: &self.flights,
        };
        (&mut self.region.0, sender)
    }

    pub fn region_token(&mut self) -> &mut region::Token<region::Identity<'d>> {
        &mut self.region.0
    }

    pub fn state_token(&mut self) -> &mut region::Token<region::Identity<'d, 1>> {
        &mut self.region.1
    }

    pub fn regions_mut(&mut self) -> &mut crate::Regions<'d> {
        &mut self.region
    }

    pub fn regions(&self) -> &crate::Regions<'d> {
        &self.region
    }

    pub fn receive(&self) -> settings::Receive {
        self.driver.layout()
    }

    pub fn driver_ref(&self) -> Reference<'d> {
        self.driver
    }

    pub(crate) fn cancel(
        &mut self,
        flight: &flight::Flight<'d, impl Class, impl Copy + 'd>,
        fd: Option<&handles::Descriptor<'d>>,
    ) -> Result<admit::Cancelled, admit::Error<crate::CancelRejection>> {
        if !flight.is_pending() {
            return Ok(admit::Cancelled::Completed);
        }
        let echo = flight.key();
        let slot = fd.map(handles::Descriptor::slot);
        let result = self.backend.try_cancel(echo, flight.native(), slot);
        if matches!(result, Err(admit::Error::Full(_))) {
            self.retry = true;
        }
        result.map_err(|error| error.with_target(echo))
    }
}
