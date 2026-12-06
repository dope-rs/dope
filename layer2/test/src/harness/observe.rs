use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{cell, marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope_core::executor::{self, session};
use dope_core::{
    driver::{
        life,
        route::{self, KeyTag, kind},
        schedule, settings,
    },
    executor::session::PROPAGATE,
};
use o3::depot::array;

use crate::harness::scenario::TIMEOUT;

/// Unbounded observations retained by an exclusively owned vector.
pub trait VecCellExt<T> {
    fn push(&self, value: T);
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T> VecCellExt<T> for cell::Cell<Vec<T>> {
    fn push(&self, value: T) {
        let mut values = self.take();
        values.push(value);
        self.set(values);
    }

    fn len(&self) -> usize {
        let values = self.take();
        let len = values.len();
        self.set(values);
        len
    }
}

/// Fixed-capacity, stack-backed event history.
#[must_use = "inspect the recorded observations and any rejected event"]
pub struct Trace<T, const N: usize> {
    values: cell::RefCell<array::Vec<T, N>>,
    failure: cell::Cell<Option<(T, Error)>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Full,
    Borrowed,
}

impl<T, const N: usize> Default for Trace<T, N> {
    fn default() -> Self {
        Self {
            values: cell::RefCell::default(),
            failure: cell::Cell::new(None),
        }
    }
}

impl<T, const N: usize> Trace<T, N> {
    /// Creates an empty fixed-capacity trace.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends an observation or returns it unchanged when full.
    pub fn push(&self, value: T) -> Result<(), (T, Error)> {
        match self.values.try_borrow_mut() {
            Ok(mut values) => values.push(value).map_err(|value| (value, Error::Full)),
            Err(_) => Err((value, Error::Borrowed)),
        }
    }

    /// Retains the first rejection until the caller inspects the observations.
    pub fn record(&self, value: T) {
        if let Err(rejected) = self.push(value)
            && let Some(first) = self.failure.replace(Some(rejected))
        {
            self.failure.set(Some(first));
        }
    }

    /// Borrows the observations in insertion order.
    pub fn values(&self) -> Result<cell::Ref<'_, [T]>, Error> {
        let failure = self.failure.take();
        let error = failure.as_ref().map(|first| first.1);
        self.failure.set(failure);
        if let Some(error) = error {
            return Err(error);
        }
        let Ok(values) = self.values.try_borrow() else {
            return Err(Error::Borrowed);
        };
        Ok(cell::Ref::map(values, |values| values.as_slice()))
    }
}

impl<'d, const N: usize> Trace<route::Erased<'d, kind::Any>, N> {
    /// Collects route-zero activations through application retirement.
    pub fn try_drain<'env: 'd>(
        core: &mut life::Core<'env, 'd, (), impl Report<Event = crate::Reported>>,
    ) -> Result<Self, session::Error<()>> {
        let values = Self::new();
        PROPAGATE.run_for(core, &values, TIMEOUT, |_app| ())?;
        Ok(values)
    }

    /// Checks the exact activation identities in observation order.
    pub fn matches(
        &self,
        expected: &[route::Operation<'d, route::KeyTag<0>>],
    ) -> Result<bool, Error> {
        let values = self.values()?;
        Ok(values.len() == expected.len()
            && values
                .iter()
                .zip(expected)
                .all(|(&actual, expected)| expected.matches(actual)))
    }
}

impl<'d, const N: usize> executor::raw::Layout<'d> for &Trace<route::Erased<'d, kind::Any>, N> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the borrowed trace has no pinned owners or operation authorities.
unsafe impl<'d, const N: usize> executor::raw::App<'d> for &Trace<route::Erased<'d, kind::Any>, N> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    fn dispatch<'event>(
        _: Pin<&mut Self>,
        _: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        ControlFlow::Continue(())
    }

    /// # Safety
    /// The runtime supplies this exact pinned reference and route-zero event.
    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        app.get_mut().record(target);
        ControlFlow::Break(())
    }
}
