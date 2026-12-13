use dope_sys::io::reactor::event::Report;
use std::{marker, mem, ops::ControlFlow, pin};

use crate::{
    client,
    control::Installed,
    driver,
    driver::{life, schedule},
    executor::{self, drain::Drain, session::Join},
};
use o3::base::cell::region;

mod error;
mod pair;
mod project;
mod resume;
mod root;
mod sealed;

pub use error::Error;
pub use pair::Pair;
pub use project::Project;
pub use resume::Resume;
pub use root::Root;
pub(in crate::topology::lending) use sealed::Sealed;

/// Lifecycle storage borrowing the exact pinned provider.
#[repr(transparent)]
pub struct Borrowed<'a, T>(pin::Pin<&'a mut T>, crate::LocalMarker<&'a ()>);

impl<'loan, O> Borrowed<'loan, O> {
    pub(crate) const fn new(owner: pin::Pin<&'loan mut O>) -> Self {
        Self(owner, marker::PhantomData)
    }

    pub fn root_client<'d, 'client>(&self) -> <O::Provider as client::Provider<'d>>::Client<'client>
    where
        'd: 'client,
        'loan: 'client,
        O: Root<'d>,
        O::Provider: 'client,
    {
        let provider = Root::provider(self.0.as_ref());
        client::Provider::provide(client::Context::new(provider))
    }
}
/// A dependent application retained by its pinned provider owner.
#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = crate, driver = 'd, lending = true)]
pub struct Bound<'app, 'd, H, T> {
    #[dispatcher(state)]
    driver: marker::PhantomData<driver::Reference<'d>>,
    #[pin]
    #[app]
    head: pin::Pin<&'app mut H>,
    #[pin]
    #[app]
    tail: T,
}

impl<'app, H, T> Bound<'app, '_, H, T> {
    pub(crate) const fn new(head: pin::Pin<&'app mut H>, tail: T) -> Self {
        const {
            assert!(mem::size_of::<Self>() == mem::size_of::<(pin::Pin<&'app mut H>, T)>());
            assert!(mem::align_of::<Self>() == mem::align_of::<(pin::Pin<&'app mut H>, T)>());
            assert!(mem::needs_drop::<Self>() == mem::needs_drop::<T>());
        }
        Self {
            driver: marker::PhantomData,
            head,
            tail,
        }
    }

    pub fn tail(self: pin::Pin<&Self>) -> pin::Pin<&T> {
        self.project_ref().tail
    }

    pub(crate) fn tail_mut(self: pin::Pin<&mut Self>) -> pin::Pin<&mut T> {
        self.project().tail
    }
}

impl<'d, H, T> Root<'d> for Bound<'_, 'd, H, T>
where
    T: Root<'d>,
{
    type Provider = T::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        Root::provider(self.project_ref().tail)
    }
}

impl<'d, H, T> Drain<'d> for Bound<'_, 'd, H, T>
where
    Self: executor::raw::App<'d>,
    T: Drain<'d>,
{
    fn begin(
        this: Installed<'_, 'd, Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        T::begin(Installed::tail(this), turn, driver);
    }

    fn progress(
        self: pin::Pin<&Self>,
        region: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        Drain::progress(Bound::tail(self), region, state)
    }

    fn force(
        this: Installed<'_, 'd, Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        T::force(Installed::tail(this), turn, driver);
    }
}

const _: () = {
    assert!(mem::size_of::<Bound<'_, '_, (), ()>>() == mem::size_of::<&mut ()>());
    assert!(mem::align_of::<Bound<'_, '_, (), ()>>() == mem::align_of::<&mut ()>());
    assert!(!mem::needs_drop::<Bound<'_, '_, (), ()>>());
};

pub trait Head<'d>: Sealed + Sized {
    type Plan<T: executor::raw::App<'d>>: executor::raw::Plan;
    type Joined<T: executor::raw::App<'d>>: executor::raw::App<'d, ParkPlan = Self::Plan<T>>;
    type Cursor: Copy + Default;
    type Time<C: Copy>;

    fn join<T: executor::raw::App<'d>>(self, tail: T, permit: Join) -> Self::Joined<T>;

    fn save<T: executor::raw::App<'d>>(plan: &Self::Plan<T>) -> Self::Cursor;

    fn time<C: Copy>(source: C) -> Self::Time<C>;
}

impl<'d> Head<'d> for () {
    type Plan<T: executor::raw::App<'d>> = T::ParkPlan;
    type Joined<T: executor::raw::App<'d>> = T;
    type Cursor = ();
    type Time<C: Copy> = ();

    fn join<T: executor::raw::App<'d>>(self, tail: T, _: Join) -> T {
        tail
    }

    fn save<T: executor::raw::App<'d>>(_: &T::ParkPlan) {
        Default::default()
    }

    fn time<C: Copy>(source: C) {
        let _ = source;
    }
}

impl<'loan, 'd: 'loan, O> Head<'d> for Borrowed<'loan, O>
where
    O: Resume<'d>,
{
    type Plan<T: executor::raw::App<'d>> = executor::raw::Flat;
    type Joined<T: executor::raw::App<'d>> = Bound<'loan, 'd, O, T>;
    type Cursor = (
        <O::ParkPlan as executor::raw::Plan>::Cursor,
        crate::LocalMarker<(&'loan (), O)>,
    );
    type Time<C: Copy> = C;

    fn join<T: executor::raw::App<'d>>(self, tail: T, _: Join) -> Self::Joined<T> {
        Bound::new(self.0, tail)
    }

    fn save<T: executor::raw::App<'d>>(plan: &executor::raw::Flat) -> Self::Cursor {
        (
            <O::ParkPlan as executor::raw::Plan>::cursor(plan),
            marker::PhantomData,
        )
    }

    fn time<C: Copy>(source: C) -> C {
        source
    }
}
