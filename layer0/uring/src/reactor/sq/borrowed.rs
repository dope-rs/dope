use std::{marker, mem};

use dope_sys::io::reactor::complete;

use crate::reactor::sq;

/// An SQE tied to every borrowed address encoded in it.
#[repr(transparent)]
pub(crate) struct Borrowed<'a>(sq::Entry, marker::PhantomData<&'a mut ()>);

impl Borrowed<'_> {
    pub(crate) const fn new(entry: sq::Entry) -> Self {
        Self(entry, marker::PhantomData)
    }

    pub(super) fn push<T: complete::Token>(
        self,
        vacancy: sq::Vacancy<'_, T>,
        token: T,
        flags: sq::Flags,
    ) {
        vacancy.push(self.0.flags(flags), token);
    }
}

const _: () = {
    assert!(mem::size_of::<Borrowed<'static>>() == mem::size_of::<sq::Entry>());
    assert!(mem::size_of::<Option<Borrowed<'static>>>() == 72);
};
