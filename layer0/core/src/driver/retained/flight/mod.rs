use crate::{driver::life::finish, io::fd::handles};
pub mod cancel;
mod complete;
pub(crate) mod raw;
mod slots;
pub mod storage;
use std::{marker, mem};

pub(crate) use complete::Complete;
use dope_sys::{engine::admit::Cancelled, table::token::host};
use route::table;
pub use slots::{Retained, RetainedFront, Slots};
pub use storage::state::{RetainedDrain, Retiring};
use table::conn;

use crate::{
    driver::{
        self,
        route::{self, kind},
    },
    io::fd::domain::retire,
};

pub(crate) const INDEX_BITS: u32 = route::SLOT_BITS;
pub(crate) const GENERATION_BITS: u32 = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(C)]
pub(crate) struct Target {
    epoch: route::Epoch,
    slot: route::indices::SlotIndex,
    kind: kind::Native,
    route: route::Route,
}

impl Target {
    fn new<Tag: route::Tag, C: kind::Flight>(target: route::Operation<'_, Tag, C>) -> Self {
        let parts = target.parts();
        Self {
            epoch: parts.epoch(),
            slot: parts.slot(),
            kind: C::FLIGHT,
            route: Tag::ROUTE,
        }
    }

    pub(crate) fn bind<'d, C: kind::Class>(
        self,
        driver: driver::Invariant<'d>,
        flight: raw::Echo,
    ) -> route::Erased<'d, C> {
        let code = if matches!(C::KIND, kind::Kind::Unspecified) {
            match self.kind {
                kind::Native::SendOwned => <kind::Send as kind::Class>::CODE,
                native => kind::Code::new(native as u8),
            }
        } else {
            C::CODE
        };
        route::Erased {
            token: route::Token::from_flight(self.epoch, self.slot, code, self.route),
            flight: Some(flight),
            driver,
            class: marker::PhantomData,
        }
    }
}

impl<'event, 'd, ID: route::Identity>
    crate::io::event::Member<
        'event,
        'd,
        crate::io::event::net::send::Owned<'d>,
        marker::PhantomData<ID>,
    >
{
    pub fn operation(&self) -> route::Operation<'d, <ID as route::Materialize<kind::Send>>::With> {
        let owned = self.get();
        let target = owned.completion.value();
        route::Operation::new(
            route::Token::from_flight(
                target.epoch,
                target.slot,
                <kind::Send as kind::Class>::CODE,
                ID::ROUTE,
            ),
            route::Brand::new(owned.driver),
        )
    }
}

#[repr(transparent)]
pub(crate) struct Arena(storage::Flights<Target, INDEX_BITS, GENERATION_BITS>);

/// Exact kernel-flight capacity derived from an existing typed resource bound.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Capacity(usize);

/// Typed flight-group requirements retained until their shared preparation.
pub struct Need<Tags, const GROUPS: usize = 1, B = ()> {
    caps: [Capacity; GROUPS],
    tags: marker::PhantomData<(Tags, B)>,
}

/// Exact connection scaling rejected by the kernel-flight slot bound.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum ScaleError {
    Product {
        capacity: conn::Capacity,
        factor: usize,
    },
    Limit {
        actual: usize,
        maximum: usize,
    },
}

impl Capacity {
    pub const fn fixed<const FLIGHTS: usize>() -> Self {
        const { assert!(FLIGHTS > 0 && FLIGHTS <= route::SLOT_MASK as usize + 1) };
        Self(FLIGHTS)
    }

    pub const fn table(capacity: table::Capacity) -> Self {
        Self(capacity.count().get())
    }

    pub const fn connections<const PER_CONNECTION: usize>(
        capacity: conn::Capacity,
    ) -> Result<Self, ScaleError> {
        const { assert!(PER_CONNECTION > 0) };
        let Some(total) = (capacity.raw() as usize).checked_mul(PER_CONNECTION) else {
            return Err(ScaleError::Product {
                capacity,
                factor: PER_CONNECTION,
            });
        };
        let maximum = route::SLOT_MASK as usize + 1;
        if total > maximum {
            return Err(ScaleError::Limit {
                actual: total,
                maximum,
            });
        }
        Ok(Self(total))
    }

    pub const fn capped<const MAX: usize>(capacity: table::Capacity) -> Self {
        const { assert!(MAX > 0) };
        let capacity = capacity.count().get();
        Self(if capacity < MAX { capacity } else { MAX })
    }

    pub(crate) const fn get(self) -> usize {
        self.0
    }
}

impl<Tag: route::Tag> Need<Tag> {
    pub const fn new(cap: Capacity) -> Self {
        Self {
            caps: [cap],
            tags: marker::PhantomData,
        }
    }
}

impl<Tag: route::Tag> Need<Tag> {
    pub fn with_tail<B>(self) -> Need<Tag, 1, B> {
        Need {
            caps: self.caps,
            tags: marker::PhantomData,
        }
    }
}

impl<A: route::Tag> Need<A> {
    pub fn pair<C: route::Tag, B>(self, other: Need<C, 1, B>) -> Need<(A, C), 2, B> {
        let Self {
            caps: [first],
            tags: marker::PhantomData,
        } = self;
        let Need {
            caps: [second],
            tags: marker::PhantomData,
        } = other;
        Need {
            caps: [first, second],
            tags: marker::PhantomData,
        }
    }
}

impl<A: route::Tag, B: route::Tag> Need<(A, B), 2> {
    pub fn push<C: route::Tag>(self, other: Need<C>) -> Need<(A, B, C), 3> {
        let Self {
            caps: [first, second],
            tags: marker::PhantomData,
        } = self;
        let Need {
            caps: [third],
            tags: marker::PhantomData,
        } = other;
        Need {
            caps: [first, second, third],
            tags: marker::PhantomData,
        }
    }
}

impl<Tags, const GROUPS: usize, B> Need<Tags, GROUPS, B> {
    const fn into_caps(self) -> [Capacity; GROUPS] {
        self.caps
    }
}

#[must_use = "prepared flight slots must be committed"]
pub struct Prepared<'a, 'd, Tags, const GROUPS: usize = 1, B = ()> {
    prepared: storage::Prepared<'a, 'd, Target, INDEX_BITS, GENERATION_BITS, GROUPS, B>,
    driver: driver::Invariant<'d>,
    tags: marker::PhantomData<Tags>,
}

#[must_use = "a reserved flight must be committed or released"]
#[repr(transparent)]
pub(crate) struct Reserved<'d, C: kind::Class = kind::Any> {
    reservation: storage::Reserved<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Invariant<'d>,
    class: marker::PhantomData<C>,
}

/// Exact kernel-flight authority bound invariantly to its driver.
/// Dropping this owner preserves any pending native completion.
#[must_use = "a live flight must reach terminal completion or quiescence"]
#[repr(transparent)]
pub struct Flight<'d, C: kind::Class = kind::Any> {
    flight: storage::Lease<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Invariant<'d>,
    class: marker::PhantomData<C>,
}

pub(crate) struct Drain<'d> {
    drain: storage::Drain<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Reference<'d>,
}

impl Arena {
    pub(crate) fn new() -> Self {
        Self(storage::Flights::new())
    }

    pub(in crate::driver) fn is_pending(&self) -> bool {
        self.0.is_pending()
    }

    pub(in crate::driver) fn finish(&self) {
        self.0.finish();
    }
}

impl<'d, Tags, const GROUPS: usize, B> Prepared<'_, 'd, Tags, GROUPS, B> {
    fn commit(
        self,
    ) -> (
        [storage::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>; GROUPS],
        driver::Invariant<'d>,
    ) {
        let Self {
            prepared,
            driver,
            tags: marker::PhantomData,
        } = self;
        let slots = prepared.groups();
        (slots, driver)
    }
}

impl<'d, Tag: route::Tag> Prepared<'_, 'd, Tag> {
    pub fn slots(self) -> Slots<'d, Tag> {
        let ([slots], driver) = self.commit();
        Slots::new(slots, driver)
    }
}

impl<'d, A: route::Tag, B: route::Tag> Prepared<'_, 'd, (A, B), 2> {
    pub fn slots(self) -> (Slots<'d, A>, Slots<'d, B>) {
        let ([first, second], driver) = self.commit();
        (Slots::new(first, driver), Slots::new(second, driver))
    }
}

impl<'d, A: route::Tag, B: route::Tag, C: route::Tag> Prepared<'_, 'd, (A, B, C), 3> {
    pub fn slots(self) -> (Slots<'d, A>, Slots<'d, B>, Slots<'d, C>) {
        let ([first, second, third], driver) = self.commit();
        (
            Slots::new(first, driver),
            Slots::new(second, driver),
            Slots::new(third, driver),
        )
    }
}

impl<'d, A: route::Tag, C: route::Tag, B> Prepared<'_, 'd, (A, C), 2, B> {
    pub fn retained_pair(self) -> (Slots<'d, A>, Retained<'d, C, B>) {
        let ([first, second], driver) = self.commit();
        (Slots::new(first, driver), Retained::new(second, driver))
    }
}

impl<'d, C: kind::Class> Reserved<'d, C> {
    pub(crate) fn key(&self) -> raw::Echo {
        raw::Echo::from_inner(self.reservation.echo())
    }

    pub(crate) fn commit(self) -> Flight<'d, C> {
        Flight {
            flight: self.reservation.commit(),
            driver: self.driver,
            class: marker::PhantomData,
        }
    }
}

impl<'d> Drain<'d> {
    pub(crate) fn new(arena: &'d Arena, driver: driver::Reference<'d>) -> Self {
        Self {
            drain: arena.0.drain(),
            driver,
        }
    }
}

impl<'d> host::Drain for Drain<'d> {
    type Driver = driver::Reference<'d>;

    fn driver(&self) -> Self::Driver {
        self.driver
    }

    type Key = raw::Echo;
    type Returned = retire::Returned;
    type Flight = Complete<'d>;
    type Echo = retire::Echo<'d>;
    type Class = handles::Retirement;

    fn bind(&self, key: raw::Echo) -> Option<Complete<'d>> {
        self.drain.bind(key.into_inner()).map(|bound| Complete {
            completion: bound,
            driver: self.driver,
            class: marker::PhantomData,
        })
    }

    fn retired(&self, returned: Self::Returned) -> host::Closed<Self::Echo, Self::Class> {
        self.driver.descriptors().retirement().bind(returned)
    }
}

impl<'d, C: kind::Class> Flight<'d, C> {
    pub(crate) fn is_pending(&self) -> bool {
        self.flight.is_pending()
    }

    pub(crate) fn key(&self) -> raw::Echo {
        raw::Echo::from_inner(self.flight.echo())
    }

    pub fn target(&self) -> route::Erased<'d, C> {
        self.flight.value().bind(self.driver, self.key())
    }

    pub fn matches(&self, target: route::Erased<'d, C, impl route::Selection>) -> bool {
        self.target().matches_flight(target)
    }

    pub(in crate::driver) fn finish(
        mut self,
        proof: &mut finish::Finish<'_, 'd, impl crate::io::Report>,
    ) {
        self.driver = proof.brand();
    }
}

const _: () = {
    assert!(mem::size_of::<Arena>() == 4 * mem::size_of::<usize>());
    assert!(mem::align_of::<Arena>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Target>() == mem::size_of::<route::Token>());
    assert!(mem::align_of::<Target>() == mem::align_of::<route::Token>());
    assert!(mem::size_of::<raw::Echo>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Flight<'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Flight<'static>>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Reserved<'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Drain<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Complete<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Slots<'static, route::KeyTag<1>>>() == mem::size_of::<usize>());
};

impl<'d, C: kind::Class> Flight<'d, C> {
    /// Submits cancellation for this exact flight without releasing its owners.
    pub fn try_cancel(
        &mut self,
        driver: &mut driver::Local<'d>,
    ) -> Result<Cancelled, cancel::Error> {
        driver.native().try_cancel(self)
    }
}

impl<'d, C: kind::Class> Flight<'d, C> {
    /// Cancellation reserves no new flight, so capacity refusal is queue fullness.
    pub fn try_stop(
        &mut self,
        driver: &mut driver::Local<'d>,
    ) -> Result<cancel::Outcome, cancel::Failure> {
        let status = match self.try_cancel(driver) {
            Ok(status) => status,
            Err(cancel::Error::Full(_)) => {
                return Ok(cancel::Outcome::Deferred);
            }
            #[cfg(target_os = "macos")]
            Err(cancel::Error::Rejected(cause)) => return Err(cause),
        };
        Ok(match status {
            Cancelled::Submitted => cancel::Outcome::Submitted,
            Cancelled::Queued => cancel::Outcome::Queued,
            Cancelled::Completed => cancel::Outcome::Completed,
        })
    }
}
