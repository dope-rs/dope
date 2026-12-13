pub mod raw;
mod sealed;

use std::{marker, mem};

use dope_sys::{
    engine::admit,
    io::{
        reactor::event::{
            Report,
            kind::{self, Native},
        },
        socket::addr,
    },
};
use o3::{
    base::{cell::region, num::Epoch},
    depot::arena::flight,
};
use route::table;
pub use sealed::echo::Echo;
pub(crate) use sealed::{Complete, Terminal};
use table::conn;

use crate::driver::{
    self,
    life::{self, finish},
    retained::{Authority, Path},
    route::{
        self,
        indices::SlotIndex,
        kind::{Any, Class, Code, Kind},
    },
};

use crate::ring::sealed::Receipt;

pub(crate) const INDEX_BITS: u32 = route::SLOT_BITS;
pub(crate) const GENERATION_BITS: u32 = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(C)]
pub(crate) struct Target {
    epoch: Epoch,
    slot: SlotIndex,
    kind: Native,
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

    pub(crate) fn token<C: Class>(self, route: route::Route) -> route::Token {
        let code = match C::KIND {
            Kind::Unspecified => Code::native(self.kind),
            _ => C::CODE,
        };
        route::Token::from_flight(self.epoch, self.slot, code, route)
    }

    pub(crate) fn bind<'d, C: Class>(
        self,
        driver: driver::Invariant<'d>,
        flight: Echo,
    ) -> route::Erased<'d, C> {
        route::Erased {
            token: self.token::<C>(self.route),
            flight: Some(flight),
            driver,
            class: marker::PhantomData,
        }
    }
}

type Vacant<'s, 'd, B> = flight::Vacant<'s, 'd, Path, Target, INDEX_BITS, GENERATION_BITS, B>;
type Reserved<'q, 'd> = flight::Reserved<'q, 'd, Path, Target, INDEX_BITS, GENERATION_BITS>;
type Bound<'d, const LAST: bool> =
    flight::Complete<'d, Path, Target, INDEX_BITS, GENERATION_BITS, LAST>;
type Cells<'d, B> = flight::Backing<'d, Path, Target, INDEX_BITS, GENERATION_BITS, B>;
type Grant<'s, 'd, B, J> = flight::Place<'s, 'd, Path, Target, INDEX_BITS, GENERATION_BITS, B, J>;
type Ready<'s, 'q, 'd, B, J> =
    flight::Staged<'s, 'q, 'd, Path, Target, INDEX_BITS, GENERATION_BITS, B, J>;
type Retire<'s, 'd, B> = flight::Retire<'s, 'd, Path, Target, INDEX_BITS, GENERATION_BITS, B>;
type Slots<'d, B = ()> = flight::Slots<'d, Path, Target, INDEX_BITS, GENERATION_BITS, B>;
pub(crate) struct Arena(flight::Store<Target, INDEX_BITS, GENERATION_BITS>);

impl Arena {
    pub(in crate::driver) fn new() -> Self {
        Self(flight::Store::new())
    }
}
type Wire = flight::Wire<Target, INDEX_BITS, GENERATION_BITS>;
type Seed<'d> = region::Token<region::Identity<'d, 0, Path>>;
pub struct Stopped<'q, 'd>(flight::Stopped<'q, 'd, Path, Target, INDEX_BITS, GENERATION_BITS>);

pub(crate) struct Installed<'d> {
    pub(super) authority: Authority,
    builder: flight::Builder<'d, Path, Target, INDEX_BITS, GENERATION_BITS>,
    pub(super) port: flight::Port<
        'd,
        Path,
        Target,
        INDEX_BITS,
        GENERATION_BITS,
        Receipt<'d>,
        life::Quiescent<'d>,
    >,
}

impl<'d> Installed<'d> {
    pub(in crate::driver) fn new(arena: &'d mut Arena, seed: Seed<'d>, host: Authority) -> Self {
        let (builder, port) = arena.0.begin(seed);
        Self {
            builder,
            port,
            authority: host,
        }
    }

    pub(crate) fn is_pending(&self) -> bool {
        self.builder.drain().is_pending()
    }

    pub(in crate::driver) fn stop(&mut self, proof: life::Quiescent<'d>) -> Stopped<'_, 'd> {
        Stopped(self.port.stop(&self.builder.drain(), proof))
    }
}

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
pub struct Prepared<'a, 'd, Tags, const GROUPS: usize = 1, B: 'd = ()> {
    prepared: flight::Prepared<'a, 'd, Path, Target, INDEX_BITS, GENERATION_BITS, GROUPS, B>,
    driver: driver::Invariant<'d>,
    tags: marker::PhantomData<Tags>,
}

/// Exact kernel-flight authority bound invariantly to its driver.
/// Dropping this owner preserves any pending native completion.
#[must_use = "a live flight must reach terminal completion or quiescence"]
#[repr(transparent)]
pub struct Flight<'d, C: Class = Any, B: Copy + 'd = ()> {
    flight: flight::Ticket<'d, Path, Target, INDEX_BITS, GENERATION_BITS, B>,
    driver: driver::Invariant<'d>,
    class: marker::PhantomData<C>,
}

impl<'d, Tag: route::Tag, B: Copy> Prepared<'_, 'd, Tag, 1, B> {
    pub fn slots(self) -> raw::Slots<'d, Tag, B> {
        raw::Slots::new(self.prepared.output(), self.driver)
    }
}

impl<'d, A: route::Tag, C: route::Tag, B: Copy> Prepared<'_, 'd, (A, C), 2, B> {
    pub fn slots(self) -> (raw::Slots<'d, A>, raw::Slots<'d, C, B>) {
        let (first, second) = self.prepared.outputs();
        (
            raw::Slots::new(first, self.driver),
            raw::Slots::new(second, self.driver),
        )
    }
}

impl<'d, A: route::Tag, B: route::Tag, C: route::Tag> Prepared<'_, 'd, (A, B, C), 3> {
    pub fn slots(self) -> (raw::Slots<'d, A>, raw::Slots<'d, B>, raw::Slots<'d, C>) {
        let [first, second, third] = self.prepared.groups();
        (
            raw::Slots::new(first, self.driver),
            raw::Slots::new(second, self.driver),
            raw::Slots::new(third, self.driver),
        )
    }
}

impl<'d, A: route::Tag, C: route::Tag, B> Prepared<'_, 'd, (A, C), 2, B> {
    pub fn split(self) -> (raw::Slots<'d, A>, raw::Backing<'d, C, B>) {
        let (first, second) = self.prepared.split();
        (
            raw::Slots::new(first, self.driver),
            raw::Backing::new(second),
        )
    }
}

impl<'d, C: Class> From<raw::Reserved<'_, 'd, C>> for Flight<'d, C> {
    fn from(reserved: raw::Reserved<'_, 'd, C>) -> Self {
        Self {
            flight: reserved.reservation.commit(),
            driver: reserved.driver,
            class: marker::PhantomData,
        }
    }
}

impl<'d, C: Class, B: Copy> Flight<'d, C, B> {
    pub(crate) fn is_pending(&self) -> bool {
        self.flight.is_pending()
    }

    pub(in crate::driver) fn native(&self) -> Native {
        self.flight.value().kind
    }

    pub(crate) fn key(&self) -> Echo {
        Echo::from_inner(self.flight.wire())
    }

    pub fn target(&self) -> route::Erased<'d, C> {
        let target = self.flight.value();
        target.bind(self.driver, self.key())
    }

    pub fn matches(&self, target: route::Erased<'d, C, impl route::Selection>) -> bool {
        target.flight == Some(self.key())
    }

    pub(in crate::driver) fn finish(
        mut self,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        self.driver = proof.brand();
    }
}

impl<'d> Flight<'d, kind::Accept, addr::Storage> {
    pub(super) fn take<'a, Tag: route::Tag<Class = kind::Accept>>(
        self,
        slots: &'a mut raw::Slots<'d, Tag, addr::Storage>,
    ) -> Result<&'a addr::Storage, Self> {
        match slots.slots.take(self.flight) {
            Ok(peer) => Ok(peer),
            Err(flight) => Err(Self { flight, ..self }),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Installed<'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Arena>() == 4 * mem::size_of::<usize>());
    assert!(mem::align_of::<Arena>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Target>() == mem::size_of::<route::Token>());
    assert!(mem::align_of::<Target>() == mem::align_of::<route::Token>());
    assert!(mem::size_of::<Echo>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Flight<'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Flight<'static>>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<raw::Reserved<'static, 'static>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<raw::Reserved<'static, 'static>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Complete<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<raw::Slots<'static, route::KeyTag<1>>>() == mem::size_of::<usize>());
};

impl<'d, C: Class, B: Copy> Flight<'d, C, B> {
    /// Submits cancellation for this exact flight without releasing its owners.
    pub fn try_cancel(
        &self,
        driver: &mut driver::Local<'d>,
    ) -> Result<admit::Cancelled, admit::Error<crate::CancelRejection>> {
        driver.cancel(self, None)
    }
}
