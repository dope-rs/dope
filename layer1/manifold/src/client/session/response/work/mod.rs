use std::mem;

use dope_core::driver::schedule::app;
pub(crate) use seal::Seal;

mod seal;

pub trait Admission: Seal {
    fn admit(&mut self) -> bool;
}

impl Admission for app::Work<'_, '_> {
    fn admit(&mut self) -> bool {
        self.permit().is_some()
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
    fn admit(&mut self) -> bool {
        self.credit.take().is_some() || self.work.permit().is_some()
    }
}

const _: () = {
    let word = mem::size_of::<usize>();
    assert!(mem::size_of::<Reserve<'static, 'static>>() == 2 * word);
};
