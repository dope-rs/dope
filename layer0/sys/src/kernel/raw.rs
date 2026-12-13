use std::{
    num,
    os::fd::{FromRawFd, OwnedFd, RawFd},
};

use crate::{
    Count, Errno,
    kernel::errno::{self, Source},
};

/// A positive errno established by one native failure or completion field.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Code(num::NonZero<i32>);

impl Code {
    /// Retains the positive error number established by one failed native call.
    ///
    /// # Safety
    /// A failed native call left this thread's errno positive and unchanged.
    pub unsafe fn last<S: Source + ?Sized>() -> Self {
        // SAFETY: the caller retains the immediately preceding native failure's positive errno.
        unsafe { Self::new(errno::read()) }
    }

    /// Retains the positive domain established by the native producer.
    ///
    /// # Safety
    /// `raw` is positive, as established by the unchanged native error field.
    pub const unsafe fn new(raw: i32) -> Self {
        Self(unsafe { num::NonZero::new_unchecked(raw) })
    }
}

impl From<Code> for Errno {
    fn from(code: Code) -> Self {
        Self(code.0)
    }
}

/// A native scalar retained with the exact domain its producer guarantees, so
/// every decoder below is total: the producer's ABI proof is discharged once at
/// construction and reused without a second range check.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Status<const MIN: libc::c_int, const MAX: libc::c_int>(libc::c_int);

impl<const MIN: libc::c_int, const MAX: libc::c_int> Status<MIN, MAX> {
    /// Retains the return domain established by one native operation.
    ///
    /// # Safety
    /// `raw` lies in `MIN..=MAX`, as guaranteed by the operation producing it.
    pub const unsafe fn new(raw: libc::c_int) -> Self {
        Self(raw)
    }
}

impl Status<-1, 0> {
    /// Decodes a native zero-or-minus-one operation without erasing errno.
    ///
    /// # Safety
    /// On failure, `S` reads this call's positive, unchanged errno.
    pub unsafe fn try_zero<S: Source + ?Sized, E: From<Errno>>(self) -> Result<(), E> {
        unsafe { self.try_exact::<0, S, E>() }
    }
}

impl Status<-1, { i32::MAX }> {
    pub(crate) unsafe fn try_size<E: From<Errno>>(raw: libc::ssize_t) -> Result<usize, E> {
        if raw == -1 {
            Err(E::from(unsafe { Code::new(errno::read()) }.into()))
        } else {
            Ok(raw as usize)
        }
    }

    /// Retains a native count whose exact syscall operand already bounds it.
    ///
    /// # Safety
    /// `raw` is the unchanged return of that count-returning syscall: native -1 or `0..=i32::MAX`.
    pub const unsafe fn from_count(raw: libc::ssize_t) -> Self {
        Self(raw as libc::c_int)
    }

    /// # Safety
    /// `raw` transfers sole ownership of a new descriptor or is -1 with unchanged positive errno.
    pub unsafe fn try_owned<S: Source + ?Sized, E: From<Errno>>(raw: RawFd) -> Result<OwnedFd, E> {
        unsafe {
            let fd = Self(raw).try_count::<S, E>()?;
            Ok(OwnedFd::from_raw_fd(fd.get().cast_signed()))
        }
    }

    /// Decodes one count-returning operation against the exact extent it was given.
    ///
    /// # Safety
    /// On failure, `S` reads this call's positive, unchanged errno.
    pub unsafe fn try_count<S: Source + ?Sized, E: From<Errno>>(self) -> Result<Count, E> {
        match Count::new(self.0 as u32) {
            Some(count) => Ok(count),
            None => Err(E::from(unsafe { Code::last::<S>() }.into())),
        }
    }
}

impl<const MAX: libc::c_int> Status<-1, MAX> {
    /// # Safety
    /// That operation reports exactly `VALUE` or -1 for these arguments.
    /// On failure, `S` reads this call's positive, unchanged errno.
    pub unsafe fn try_exact<const VALUE: libc::c_int, S: Source + ?Sized, E: From<Errno>>(
        self,
    ) -> Result<(), E> {
        const { assert!(0 <= VALUE && VALUE <= MAX) };
        if self.0 == VALUE {
            Ok(())
        } else {
            // SAFETY: the caller retains this failed call's positive, unchanged errno.
            Err(E::from(unsafe { Code::last::<S>() }.into()))
        }
    }
}

impl Status<0, { i32::MAX }> {
    /// Decodes zero or a directly reported positive errno.
    pub fn try_direct(self) -> Result<(), Errno> {
        match num::NonZero::new(self.0) {
            Some(code) => Err(Errno(code)),
            None => Ok(()),
        }
    }
}
