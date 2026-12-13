use dope_sys::{
    engine::admit,
    io::reactor::{self, event::kind},
};
use std::mem;

use crate::{
    Errno,
    driver::{self, result, retained::flight},
    io::{
        event::Entry,
        fd::handles::{self, Descriptor},
    },
};

#[must_use = "a pending establishment owns its descriptor and completion authority"]
#[repr(C)]
pub struct Owner<'d, K: kind::Flight> {
    fd: Descriptor<'d>,
    flight: flight::Flight<'d, K>,
}

impl<'d, K: kind::Flight> Owner<'d, K> {
    pub fn try_cancel<'a>(
        &self,
        driver: impl Into<driver::Sender<'a, 'd>>,
    ) -> Result<(), admit::Error<crate::CancelRejection>>
    where
        'd: 'a,
    {
        driver.into().cancel(&self.flight, Some(&self.fd))?;
        Ok(())
    }

    pub const fn fd(&self) -> &Descriptor<'d> {
        &self.fd
    }

    pub fn complete<V: Copy>(self, done: &Entry<'d, K, V>) -> super::Completion<'d, K, V> {
        if !self.flight.matches(done.token()) {
            return Err(self);
        }
        Ok((self.fd, *done.outcome()))
    }

    pub(crate) fn new(fd: Descriptor<'d>, flight: flight::Flight<'d, K>) -> Self {
        Self { fd, flight }
    }
}

/// Exact cause of a socket submission rejection.
#[derive(Debug)]
pub enum Cause {
    Submit(result::SubmitError),
    Option(Errno),
}

impl From<reactor::Full> for Cause {
    fn from(full: reactor::Full) -> Self {
        Self::Submit(full.into())
    }
}

impl From<Errno> for Cause {
    fn from(cause: Errno) -> Self {
        Self::Option(cause)
    }
}

#[must_use = "a rejected establishment retains its exact descriptor and cause"]
pub struct Rejection<'d> {
    fd: handles::Descriptor<'d>,
    cause: Cause,
}

impl<'d> From<((handles::Descriptor<'d>, driver::Invariant<'d>), Cause)> for Rejection<'d> {
    fn from(((fd, _), cause): ((handles::Descriptor<'d>, driver::Invariant<'d>), Cause)) -> Self {
        Self { fd, cause }
    }
}

impl<'d> Rejection<'d> {
    pub fn into_parts(self) -> (handles::Descriptor<'d>, Cause) {
        (self.fd, self.cause)
    }
}

const _: () = {
    assert!(mem::size_of::<Rejection<'_>>() == mem::size_of::<(handles::Descriptor<'_>, Cause)>());
    assert!(
        mem::align_of::<Rejection<'_>>() == mem::align_of::<(handles::Descriptor<'_>, Cause)>()
    );
};

const _: () = {
    assert!(
        mem::size_of::<Owner<'_, kind::Tuning>>()
            == mem::size_of::<(Descriptor<'_>, flight::Flight<'_, kind::Tuning>)>()
    );
    assert!(
        mem::align_of::<Owner<'_, kind::Tuning>>()
            == mem::align_of::<(Descriptor<'_>, flight::Flight<'_, kind::Tuning>)>()
    );
    assert!(mem::offset_of!(Owner<'_, kind::Tuning>, fd) == 0);
    assert!(
        mem::size_of::<Owner<'_, kind::Connect>>()
            == mem::size_of::<(Descriptor<'_>, flight::Flight<'_, kind::Connect>)>()
    );
    assert!(mem::offset_of!(Owner<'_, kind::Connect>, fd) == 0);
};
