use std::os::fd;

use dope_sys::engine::register;

pub(in crate::driver::life::domain) trait Registration<Q> {
    fn bind(self, owner: &mut register::Owner<Q>) -> Option<register::Source<'_>>;
}

impl Registration<()> for () {
    fn bind(self, _: &mut register::Owner<()>) -> Option<register::Source<'_>> {
        None
    }
}

impl<Q: fd::AsFd> Registration<Q> for register::Interest {
    fn bind(self, owner: &mut register::Owner<Q>) -> Option<register::Source<'_>> {
        Some(owner.bind(self))
    }
}
