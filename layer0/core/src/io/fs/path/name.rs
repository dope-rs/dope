use std::{fmt::Debug, num::NonZeroU8};

use o3::{
    alloc,
    buffer::{
        self,
        storage::text::{Clean, Suffix, Terminated},
    },
    mem::Rejected,
};

use crate::io::fs::{Dir, path::RelativeOpenError};

type Joined<T> = Result<(Dir, Terminated), Rejected<T, RelativeOpenError>>;

pub trait Name: buffer::raw::Source + Sized {
    type Part: Debug;

    fn store(bytes: Clean<Self>) -> Self::Part;
    fn try_join(base: Self::Part, dir: &Dir, suffix: Suffix<'_>) -> Joined<Self::Part>;
}

impl<'a> Name for &'a [u8] {
    type Part = &'a [NonZeroU8];

    fn store(bytes: Clean<Self>) -> Self::Part {
        bytes.into_part()
    }

    fn try_join(base: Self::Part, dir: &Dir, suffix: Suffix<'_>) -> Joined<Self::Part> {
        let name = match Terminated::try_copy(base, suffix) {
            Ok(name) => name,
            Err(cause) => return Err(Rejected::new(base, RelativeOpenError::Allocation(cause))),
        };
        match dir.try_retain() {
            Ok(dir) => Ok((dir, name)),
            Err(cause) => Err(Rejected::new(base, RelativeOpenError::Retain(cause))),
        }
    }
}

impl Name for Vec<u8> {
    type Part = Clean<Self>;

    fn store(bytes: Clean<Self>) -> Self::Part {
        bytes
    }

    fn try_join(base: Self::Part, dir: &Dir, suffix: Suffix<'_>) -> Joined<Self::Part> {
        let name = match Terminated::try_append(base, suffix) {
            Ok(name) => name,
            Err(failed) => {
                let (base, cause) = failed.into_parts();
                return Err(Rejected::new(base, RelativeOpenError::Allocation(cause)));
            }
        };
        match dir.try_retain() {
            Ok(dir) => Ok((dir, name)),
            Err(cause) => Err(Rejected::new(
                name.into_base(),
                RelativeOpenError::Retain(cause),
            )),
        }
    }
}

pub(super) fn copy(
    base: &[NonZeroU8],
    suffix: Suffix<'_>,
) -> Result<Box<std::ffi::CStr>, alloc::Error> {
    Ok(Terminated::try_copy(base, suffix)?.into_boxed())
}
