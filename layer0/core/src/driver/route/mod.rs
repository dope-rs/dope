pub mod indices;
use core::{convert::Infallible, fmt, hash, marker, mem};

pub use erased::Erased;
use indices::SlotIndex;
use o3::{
    base::{cell::region, num::Epoch},
    buffer::resident,
};
pub(crate) use token::Brand;
pub use token::{Token, control::Control};

use dope_sys::io::reactor::event::kind::{
    Accept, Connect, Open, Poll, Read, Recv, Send, Socket, Sync, Tuning, Write,
};

use crate::driver::route;

mod erased;
pub mod lease;
pub mod table;
mod token;

pub(crate) const FRAMEWORK: u8 = 255;
pub(crate) const CAPACITY: usize = u8::MAX as usize + 1;

pub(crate) const SHIFT: u32 = 56;
pub(crate) const KIND_SHIFT: u32 = 48;
pub const SLOT_BITS: u32 = 24;
pub const SLOT_MASK: u64 = (1 << SLOT_BITS) - 1;
pub(crate) const AUX_SHIFT: u32 = SLOT_BITS;
pub(crate) const AUX_BITS: u32 = KIND_SHIFT - AUX_SHIFT;
pub(crate) const AUX_VALUE_MASK: u32 = (1 << AUX_BITS) - 1;
pub(crate) const AUX_MASK: u64 = (AUX_VALUE_MASK as u64) << AUX_SHIFT;

/// A validated application route identity. The framework route cannot be
/// constructed as an `Id`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Id(u8);

/// The route namespace observed on a token or event.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[repr(transparent)]
pub struct Route(u8);

pub trait Selection: kind::Sealed + Copy {
    const FIXED: Option<Route>;
    const EMPTY: bool = false;
    fn select(route: Route) -> Option<Self>;
    fn into_route(self) -> Route;
}

/// Selects no completion or the exact route of the registered application owner.
pub trait Scope<R: App>: Selection {}

impl<R: App> Scope<R> for Infallible {}
impl<R: App> Scope<R> for marker::PhantomData<R> {}

impl kind::Sealed for Route {}

impl Selection for Route {
    const FIXED: Option<Route> = None;

    fn select(route: Route) -> Option<Self> {
        Some(route)
    }

    fn into_route(self) -> Route {
        self
    }
}

impl Selection for Infallible {
    const FIXED: Option<Route> = None;
    const EMPTY: bool = true;

    fn select(_: Route) -> Option<Self> {
        None
    }

    fn into_route(self) -> Route {
        match self {}
    }
}

impl<R: App> Selection for marker::PhantomData<R> {
    const FIXED: Option<Route> = Some(R::ROUTE);

    fn select(route: Route) -> Option<Self> {
        (route == R::ROUTE).then_some(marker::PhantomData)
    }

    fn into_route(self) -> Route {
        R::ROUTE
    }
}

impl Id {
    pub(in crate::driver) const COUNT: usize = FRAMEWORK as usize;

    pub(in crate::driver) fn all() -> impl ExactSizeIterator<Item = Self> {
        (0..FRAMEWORK).map(Self)
    }

    pub(crate) const fn for_tag<Tag: route::Tag>() -> Self {
        const { assert!(Tag::ROUTE.raw() != FRAMEWORK) };
        Self(Tag::ROUTE.raw())
    }

    pub const fn fixed<const ID: u8>() -> Self {
        const { assert!(ID != FRAMEWORK, "framework route is reserved") };
        Self(ID)
    }

    /// Exact numeric identity, for hash domains and retained diagnostics.
    pub const fn raw(self) -> u8 {
        self.0
    }

    pub(crate) const fn into_route(self) -> Route {
        Route(self.0)
    }
}

impl Route {
    pub(crate) const FRAMEWORK: Self = Self(FRAMEWORK);

    pub(crate) const fn app(self) -> Option<Id> {
        if self.is_framework() {
            None
        } else {
            Some(Id(self.0))
        }
    }

    pub(crate) const fn from_bits(raw: u8) -> Self {
        Self(raw)
    }

    pub const fn is_framework(self) -> bool {
        self.0 == FRAMEWORK
    }

    pub(crate) const fn raw(self) -> u8 {
        self.0
    }
}

impl From<Id> for Route {
    fn from(id: Id) -> Self {
        Self(id.raw())
    }
}

impl TryFrom<Route> for Id {
    type Error = Route;

    fn try_from(route: Route) -> Result<Self, Self::Error> {
        route.app().ok_or(route)
    }
}

/// A route tag carrying its operation class as a type.
///
///
#[derive(Clone, Copy, Debug)]
pub struct KeyTag<const ROUTE: u8, C: kind::Class = kind::Any>(marker::PhantomData<C>);

/// A framework-owned route tag for one registered operation class.
#[derive(Clone, Copy)]
pub struct FrameworkTag<C: kind::Class>(marker::PhantomData<C>);

/// A route tag carries its identity through every invariant branded target.
pub trait Tag: Copy {
    const ROUTE: Route;
    type Class: kind::Class;
}

/// Proves that a target tag may be materialized as one operation class.
pub trait Select<C: kind::Class>: Tag {}

impl<const ROUTE: u8> Select<Accept> for KeyTag<ROUTE, Accept> {}
impl<const ROUTE: u8> Select<Poll> for KeyTag<ROUTE, Poll> {}
impl<const ROUTE: u8> Select<Recv> for KeyTag<ROUTE, Recv> {}
impl<const ROUTE: u8> Select<Send> for KeyTag<ROUTE, Send> {}
impl<const ROUTE: u8> Select<Socket> for KeyTag<ROUTE, Socket> {}
impl<const ROUTE: u8> Select<Connect> for KeyTag<ROUTE, Connect> {}
impl<const ROUTE: u8> Select<kind::Shutdown> for KeyTag<ROUTE, kind::Shutdown> {}
impl<const ROUTE: u8> Select<Open> for KeyTag<ROUTE, Open> {}
impl<const ROUTE: u8> Select<kind::OneShot> for KeyTag<ROUTE, kind::OneShot> {}
impl<const ROUTE: u8> Select<kind::ReadyQueue> for KeyTag<ROUTE, kind::ReadyQueue> {}
impl<const ROUTE: u8> Select<Tuning> for KeyTag<ROUTE, Tuning> {}
impl<const ROUTE: u8> Select<Write> for KeyTag<ROUTE, Write> {}
impl<const ROUTE: u8> Select<Sync> for KeyTag<ROUTE, Sync> {}
impl<const ROUTE: u8> Select<Read> for KeyTag<ROUTE, Read> {}
impl Select<Accept> for FrameworkTag<Accept> {}
impl Select<Recv> for FrameworkTag<Recv> {}
impl Select<Send> for FrameworkTag<Send> {}
impl Select<Socket> for FrameworkTag<Socket> {}
impl Select<Connect> for FrameworkTag<Connect> {}
impl Select<kind::Shutdown> for FrameworkTag<kind::Shutdown> {}
impl Select<Open> for FrameworkTag<Open> {}
impl Select<kind::OneShot> for FrameworkTag<kind::OneShot> {}
impl Select<kind::ReadyQueue> for FrameworkTag<kind::ReadyQueue> {}
impl Select<Tuning> for FrameworkTag<Tuning> {}
impl Select<Write> for FrameworkTag<Write> {}
impl Select<Sync> for FrameworkTag<Sync> {}
impl Select<Read> for FrameworkTag<Read> {}

/// A route tag proven to belong to the application namespace.
pub trait App: Tag + kind::Sealed {
    const ID: Id;
}

/// One application route identity usable in every operation class.
///
/// It carries [`Select`]'s class selection instead of a `const ID: u8` brand,
/// so it adds no authority the class marker withheld.
pub trait Identity:
    App<Class = kind::Any>
    + Eq
    + hash::Hash
    + Materialize<Accept>
    + Materialize<Poll>
    + Materialize<Recv>
    + Materialize<Send>
    + Materialize<Socket>
    + Materialize<Connect>
    + Materialize<kind::Shutdown>
    + Materialize<Open>
    + Materialize<kind::OneShot>
    + Materialize<kind::ReadyQueue>
    + Materialize<Tuning>
    + Materialize<Write>
    + Materialize<Sync>
    + Materialize<Read>
{
    type Path: resident::Payer + fmt::Debug;
}

/// One route identity materialized as a specific operation class.
///
/// The class a route is used in is part of the tag's type, so naming it is a
/// type-level projection this trait carries for an unspecified class.
pub trait Materialize<C: kind::Class>: Tag<Class = kind::Any> {
    type With: App<Class = C> + Select<C>;
}

impl<const ROUTE: u8> Identity for KeyTag<ROUTE, kind::Any> {
    type Path = region::Rank<ROUTE, (((), ()), ())>;
}

impl<const ROUTE: u8, C: kind::Class> Materialize<C> for KeyTag<ROUTE, kind::Any>
where
    KeyTag<ROUTE, C>: App<Class = C> + Select<C>,
{
    type With = KeyTag<ROUTE, C>;
}

/// A tag carries only its route and class as types, so every value of one tag
/// type is the same identity and hashes by that route.
impl<const ROUTE: u8, C: kind::Class> PartialEq for KeyTag<ROUTE, C> {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl<const ROUTE: u8, C: kind::Class> Eq for KeyTag<ROUTE, C> {}

impl<const ROUTE: u8, C: kind::Class> hash::Hash for KeyTag<ROUTE, C> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        state.write_u8(ROUTE);
    }
}

impl<const ROUTE: u8, C: kind::Class> Tag for KeyTag<ROUTE, C> {
    const ROUTE: Route = Id::fixed::<ROUTE>().into_route();
    type Class = C;
}

impl<const ROUTE: u8, C: kind::Class> App for KeyTag<ROUTE, C> {
    const ID: Id = Id::fixed::<ROUTE>();
}

impl<const ROUTE: u8, C: kind::Class> kind::Sealed for KeyTag<ROUTE, C> {}

impl<C: kind::Class> Tag for FrameworkTag<C> {
    const ROUTE: Route = Route::FRAMEWORK;
    type Class = C;
}

impl<T: Tag<Class = kind::Any>, C: kind::Class> Select<C> for T {}
/// One operation identity branded by its driver lifetime and route.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Operation<'d, T: Tag, C: kind::Class = <T as Tag>::Class> {
    token: Token,
    driver: Brand<'d, T>,
    class: marker::PhantomData<C>,
}

impl<'d, T: Tag, C: kind::Class> Operation<'d, T, C> {
    pub(crate) const fn new(token: Token, driver: Brand<'d, T>) -> Self {
        Self {
            token,
            driver,
            class: marker::PhantomData,
        }
    }

    pub fn matches(self, target: Erased<'d, C>) -> bool {
        self.token == target.token
    }

    pub const fn parts(self) -> table::Parts<T> {
        table::Parts::new(self.token.slot(), self.token.epoch())
    }

    pub const fn erase_route(self) -> Erased<'d, C> {
        Erased {
            token: self.token,
            flight: None,
            driver: self.driver.driver,
            class: marker::PhantomData,
        }
    }

    pub(crate) const fn into_token(self) -> Token {
        self.token
    }
}

impl<T: Tag, C: kind::Class> PartialEq for Operation<'_, T, C> {
    fn eq(&self, other: &Self) -> bool {
        self.token == other.token
    }
}

impl<T: Tag, C: kind::Class> Eq for Operation<'_, T, C> {}

impl<T: Tag, C: kind::Class> hash::Hash for Operation<'_, T, C> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.token.hash(state);
    }
}

/// A class-typed operation that belongs to another route.
pub struct Mismatch<'d, T: Tag, C: kind::Class> {
    target: Erased<'d, C>,
    tag: marker::PhantomData<T>,
}

impl<'d, T: Tag, C: kind::Class> Mismatch<'d, T, C> {
    pub fn into_target(self) -> Erased<'d, C> {
        self.target
    }
}

pub mod kind;

pub const SHUTDOWN: Control = Control::new(<kind::Shutdown as kind::Class>::CODE, SlotIndex::ZERO);

const _: () = {
    assert!(
        mem::size_of::<Mismatch<'static, KeyTag<1>, Send>>()
            == mem::size_of::<Erased<'static, Send>>()
    );
};
const _: () = assert!(mem::size_of::<Id>() == mem::size_of::<u8>());
const _: () = assert!(mem::size_of::<Route>() == mem::size_of::<u8>());
const _: () = {
    assert!(mem::size_of::<Operation<'static, KeyTag<1>>>() == mem::size_of::<Token>());
    assert!(mem::align_of::<Operation<'static, KeyTag<1>>>() == mem::align_of::<Token>());
};

/// Zero-sized constructor branding table identities with one driver.
#[derive(Clone, Copy, Debug)]
pub struct Space<'d, Tag: route::Tag> {
    pub(in crate::driver) driver: route::Brand<'d, Tag>,
}

impl<'d, Tag: route::Tag> Space<'d, Tag> {
    pub const fn bind(self, slot: indices::SlotIndex, epoch: Epoch) -> route::Target<'d, Tag> {
        route::Target {
            parts: table::Parts::new(slot, epoch),
            driver: self.driver,
        }
    }

    pub fn parse<C: kind::Class>(
        self,
        target: route::Erased<'d, C, impl Selection>,
    ) -> Result<route::Operation<'d, Tag, C>, route::Mismatch<'d, Tag, C>>
    where
        Tag: route::Select<C>,
    {
        if target.route() != Tag::ROUTE {
            return Err(Mismatch {
                target: target.erase_route(),
                tag: marker::PhantomData,
            });
        }
        Ok(route::Operation::new(target.into_token(), self.driver))
    }
}

const _: () = assert!(mem::size_of::<Space<'static, route::KeyTag<1>>>() == 0);

/// One generation-checked target branded by its driver lifetime and route.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Target<'d, Tag: route::Tag> {
    parts: table::Parts<Tag>,
    pub(in crate::driver) driver: route::Brand<'d, Tag>,
}

impl<'d, Tag: route::Tag> Target<'d, Tag> {
    pub const fn space(self) -> Space<'d, Tag> {
        let Self { driver, .. } = self;
        Space { driver }
    }

    pub const fn parts(self) -> table::Parts<Tag> {
        self.parts
    }

    pub const fn slot(self) -> indices::SlotIndex {
        self.parts.slot()
    }

    pub const fn epoch(self) -> Epoch {
        self.parts.epoch()
    }

    pub const fn bind<T>(self, value: T) -> route::Bound<'d, Tag, T> {
        Bound {
            target: self,
            value,
        }
    }

    pub const fn operation<C: kind::Class>(self) -> route::Operation<'d, Tag, C>
    where
        Tag: route::Select<C>,
    {
        let Self { parts, driver } = self;
        route::Operation::new(route::Token::encode::<Tag, C>(parts), driver)
    }

    pub const fn dispatch(self) -> route::Operation<'d, Tag> {
        let Self { parts, driver } = self;
        route::Operation::new(route::Token::from_parts(parts), driver)
    }
}

impl<'d, Tag: route::Tag, C: kind::Class> From<&route::Operation<'d, Tag, C>> for Target<'d, Tag> {
    fn from(op: &route::Operation<'d, Tag, C>) -> Self {
        Self {
            parts: op.parts(),
            driver: op.driver,
        }
    }
}

impl<Tag: route::Tag> PartialEq for Target<'_, Tag> {
    fn eq(&self, other: &Self) -> bool {
        self.parts == other.parts
    }
}

impl<Tag: route::Tag> Eq for Target<'_, Tag> {}

impl<Tag: route::Tag> hash::Hash for Target<'_, Tag> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.parts.hash(state);
    }
}

const _: () = {
    assert!(mem::size_of::<Target<'static, route::KeyTag<1>>>() == mem::size_of::<route::Token>());
    assert!(
        mem::align_of::<Target<'static, route::KeyTag<1>>>() == mem::align_of::<route::Token>()
    );
};

/// Affine submission input paired with its exact target.
///
#[must_use = "bound submission input must be submitted or dropped"]
pub struct Bound<'d, Tag: route::Tag, T> {
    target: route::Target<'d, Tag>,
    value: T,
}

impl<'d, Tag: route::Tag, T> Bound<'d, Tag, T> {
    pub(crate) fn into_parts(self) -> (route::Target<'d, Tag>, T) {
        (self.target, self.value)
    }
}
