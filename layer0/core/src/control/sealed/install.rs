use std::{marker::PhantomData, mem, pin::Pin};

use crate::{control, executor::drive::turn::modes, topology::lending};

#[repr(transparent)]
pub struct Installed<'step, 'd: 'step, D>(Pin<&'step mut D>, crate::LocalMarker<&'d ()>);

impl<'step, 'd, D> Installed<'step, 'd, D> {
    pub(crate) fn from_turn<S>(mode: &'step mut modes::App<'_, '_, 'd, D, D, S>) -> Self
    where
        D: crate::executor::raw::App<'d>,
    {
        Self(mode.token.pin_mut(mode.stored).project().app, PhantomData)
    }

    pub fn inspect(self) -> Pin<&'step D> {
        self.0.into_ref()
    }

    pub fn view(self) -> D::View<'step>
    where
        D: control::Project<'d>,
    {
        D::project(control::Loan(self.0, self.1))
    }
}

impl<'step, 'd, H, T> Installed<'step, 'd, lending::Bound<'_, 'd, H, T>> {
    pub(crate) fn tail(self) -> Installed<'step, 'd, T> {
        Installed(self.0.tail_mut(), self.1)
    }
}

const _: () = assert!(mem::size_of::<Installed<'_, '_, ()>>() == mem::size_of::<&()>());
