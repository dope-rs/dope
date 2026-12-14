use std::{marker, mem, time};

use dope_sys::{kernel, ring::enter};

use crate::{
    Ring, error,
    reactor::{ring, sq},
};

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Timeout(pub(crate) ring::ffi::Timespec);

#[must_use = "an enter snapshot must be submitted, waited, or committed exactly once"]
pub struct Enter<'a, T> {
    owner: marker::PhantomData<&'a mut Ring<T>>,
    binding: ring::ffi::Binding<'a>,
    submit: sq::Pending,
    sq_flags: u32,
}

impl TryFrom<time::Duration> for Timeout {
    type Error = enter::Overflow;

    fn try_from(value: time::Duration) -> Result<Self, Self::Error> {
        let seconds =
            i64::try_from(value.as_secs()).map_err(|_error| enter::Overflow::new(value))?;
        Ok(Self(ring::ffi::Timespec {
            seconds,
            nanoseconds: i64::from(value.subsec_nanos()),
        }))
    }
}

impl<'a, T> Enter<'a, T> {
    pub(crate) fn new(queue: &'a mut sq::State, binding: ring::ffi::Binding<'a>) -> Self {
        queue.publish();
        Self::snapshot(queue, binding)
    }

    pub(super) fn snapshot(queue: &'a mut sq::State, binding: ring::ffi::Binding<'a>) -> Self {
        Self {
            owner: marker::PhantomData,
            binding,
            submit: queue.pending(),
            sq_flags: queue.flags(),
        }
    }
}

impl<T> Enter<'_, T> {
    pub fn try_submit(self) -> Result<(), kernel::Errno<error::Enter>> {
        use crate::reactor::ring::ffi;

        let overflow = self.sq_flags & ffi::SQ_CQ_OVERFLOW != 0;
        self.binding.try_enter::<false>(self.submit, overflow, None)
    }

    pub fn try_wait(self, timeout: Option<&Timeout>) -> Result<(), kernel::Errno<error::Enter>> {
        self.binding.try_enter::<true>(self.submit, false, timeout)
    }

    pub fn try_commit(self) -> Result<enter::Progress, kernel::Errno<error::Enter>> {
        use crate::reactor::ring::ffi;

        let progress = self.sq_flags & (ffi::SQ_TASKRUN | ffi::SQ_CQ_OVERFLOW) != 0;
        if self.submit.is_zero() && !progress {
            return Ok(enter::Progress::Idle);
        }
        self.binding
            .try_enter::<false>(self.submit, progress, None)?;
        Ok(enter::Progress::Entered)
    }
}

const _: () = {
    assert!(mem::size_of::<Timeout>() == 16);
    assert!(mem::align_of::<Timeout>() == 8);
    assert!(mem::size_of::<ring::ffi::Timespec>() == mem::size_of::<Timeout>());
    assert!(mem::align_of::<ring::ffi::Timespec>() == mem::align_of::<Timeout>());
    assert!(mem::size_of::<Enter<'static, ()>>() == 12);
    assert!(mem::align_of::<Enter<'static, ()>>() == 4);
};
