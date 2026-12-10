use std::{marker, mem};

use dope_sys::io::reactor::complete;

use crate::reactor::sq;

/// An SQE tied to every borrowed address encoded in it.
#[repr(transparent)]
pub struct Borrowed<'a>(pub(super) sq::Entry, marker::PhantomData<&'a mut ()>);

impl<'a> Borrowed<'a> {
    pub(crate) const fn new(entry: sq::Entry) -> Self {
        Self(entry, marker::PhantomData)
    }

    pub(crate) fn user_data<T: complete::raw::Token>(self, token: T) -> sq::Submit<'a, T> {
        self.0.bind(token)
    }
}

const _: () = {
    assert!(mem::size_of::<Borrowed<'static>>() == mem::size_of::<sq::Entry>());
    assert!(mem::size_of::<Option<Borrowed<'static>>>() == 72);
};
