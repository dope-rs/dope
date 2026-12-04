use std::{mem, task};

use dope_core::driver::schedule::app;
pub(crate) use seal::Seal;

mod seal;

pub trait Admission: Seal {
    fn admit(&mut self) -> task::Poll<()>;
}

impl Admission for app::Work<'_, '_> {
    fn admit(&mut self) -> task::Poll<()> {
        match self.permit() {
            Some(_) => task::Poll::Ready(()),
            None => task::Poll::Pending,
        }
    }
}

pub(crate) struct Reserve<'turn, 'd> {
    work: app::Work<'turn, 'd>,
    credit: Option<app::Permit<'turn, 'd>>,
}

impl<'turn, 'd> Reserve<'turn, 'd> {
    pub(crate) const fn new(work: app::Work<'turn, 'd>, permit: app::Permit<'turn, 'd>) -> Self {
        Self {
            work,
            credit: Some(permit),
        }
    }
}

impl Admission for Reserve<'_, '_> {
    fn admit(&mut self) -> task::Poll<()> {
        if self.credit.take().is_some() {
            task::Poll::Ready(())
        } else {
            self.work.admit()
        }
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Reserve<'static, 'static>>() == 2 * word);
};
