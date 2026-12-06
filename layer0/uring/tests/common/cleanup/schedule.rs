use std::{cell::Cell, num::NonZero};

use dope_sys::{kernel, memory, ring::map};

const ERRORS: [NonZero<libc::c_int>; 2] = {
    assert!(libc::ENOMEM > 0 && libc::EAGAIN > 0);
    [
        NonZero::<u32>::MIN
            .saturating_add(libc::ENOMEM as u32 - 1)
            .cast_signed(),
        NonZero::<u32>::MIN
            .saturating_add(libc::EAGAIN as u32 - 1)
            .cast_signed(),
    ]
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failure {
    address: *mut std::ffi::c_void,
    pub length: usize,
    code: NonZero<std::ffi::c_int>,
}

thread_local! {
    static ACTIVE: Cell<Option<[Option<Failure>; 2]>> = const { Cell::new(None) };
}

#[derive(Debug)]
pub enum Error {
    Active,
    Missing([Option<Failure>; 2]),
}

/// Records a native unmap attempt and returns its scheduled error, if any.
pub(crate) fn intercept(
    address: *mut std::ffi::c_void,
    length: usize,
) -> Option<NonZero<std::ffi::c_int>> {
    ACTIVE
        .try_with(|state| {
            let mut failures = state.get()?;
            let index = failures.iter().position(Option::is_none)?;
            let code = ERRORS[index];
            failures[index] = Some(Failure {
                address,
                length,
                code,
            });
            state.set(Some(failures));
            Some(code)
        })
        .unwrap_or(None)
}

impl Failure {
    /// Injects two ordered unmap failures on the current owning thread.
    pub fn try_inject<T>(run: impl FnOnce() -> T) -> Result<(T, [Self; 2]), Error> {
        ACTIVE.with(|state| {
            if state.get().is_some() {
                return Err(Error::Active);
            }
            state.set(Some([None; 2]));
            let output = run();
            let Some(failures) = state.take() else {
                unreachable!("active")
            };
            match failures {
                [Some(first), Some(second)] => {
                    assert_eq!(
                        (first.address, first.length),
                        (second.address, second.length)
                    );
                    Ok((output, [first, second]))
                }
                failures => Err(Error::Missing(failures)),
            }
        })
    }

    pub fn retry<P: PartialEq, C: memory::Cleanup<P>>(
        state: C,
        primary: P,
    ) -> Result<[C::Error; 2], P>
    where
        C::Error: PartialEq,
    {
        let attempt = |state: C| {
            assert!(state.primary() == primary);
            let failure = state.failure();
            let mut reports = 0;
            let result = state.try_close(|reported| {
                assert!(reported == failure);
                reports += 1;
            });
            assert_eq!(reports, 1);
            (result, failure)
        };
        let (next, first) = attempt(state);
        let next = match next {
            Err(state) => state,
            Ok(early) => return Err(early),
        };
        let (done, second) = attempt(next);
        assert!(done.is_ok_and(|value| value == primary));
        Ok([first, second])
    }
}

impl<O> From<map::Failure<kernel::Errno<O>>> for Failure {
    fn from(failure: map::Failure<kernel::Errno<O>>) -> Self {
        let (address, length, error) = failure.into_parts();
        Self {
            address,
            length: length.get(),
            code: error.code(),
        }
    }
}

impl<O> TryFrom<map::Storage<kernel::Errno<O>>> for Failure {
    type Error = map::Storage<kernel::Errno<O>>;

    fn try_from(error: Self::Error) -> Result<Self, Self::Error> {
        match error {
            map::Storage::Ring(failure) => Ok(failure.into()),
            other => Err(other),
        }
    }
}

impl TryFrom<memory::Error> for Failure {
    type Error = memory::Error;

    fn try_from(error: Self::Error) -> Result<Self, Self::Error> {
        match error {
            memory::Error::Unmap {
                address,
                bytes,
                cause,
            } => Ok(Self {
                address,
                length: bytes.get(),
                code: cause.code(),
            }),
            other => Err(other),
        }
    }
}
