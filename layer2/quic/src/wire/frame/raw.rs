use o3::buffer::write::{self, Sink};
use std::{convert::Infallible, mem::MaybeUninit, ptr};

pub(crate) trait Writer<const REQUESTED: bool = false> {
    type ExactError;

    /// Raw destinations require the original admitted, disjoint extent.
    /// Checked reference destinations perform their own admission.
    unsafe fn write<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Self::ExactError>;
}

impl<W: Sink> Writer for &mut W {
    type ExactError = W::Error;

    unsafe fn write<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Self::ExactError> {
        (**self).write_slices(parts)
    }
}

impl<W: Sink> Writer<true> for &mut W {
    type ExactError = (W::Error, usize);

    unsafe fn write<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Self::ExactError> {
        match (**self).write_slices(parts) {
            Ok(()) => Ok(()),
            Err(error) => Err((error, parts.iter().map(|part| part.len()).sum())),
        }
    }
}

impl<const REQUESTED: bool, const TAG: usize, T> Writer<REQUESTED>
    for write::raw::Spare<'_, TAG, T>
{
    type ExactError = Infallible;

    unsafe fn write<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Self::ExactError> {
        // SAFETY: the packet issuer retained the complete admitted suffix.
        let (len, spare) = unsafe { self.spare_parts() };
        // SAFETY: the same admitted suffix is disjoint from every part.
        *len += unsafe { copy(spare, parts) } as u32;
        Ok(())
    }
}

impl<const REQUESTED: bool> Writer<REQUESTED> for write::raw::Slice<'_> {
    type ExactError = Infallible;

    unsafe fn write<const N: usize>(&mut self, parts: [&[u8]; N]) -> Result<(), Self::ExactError> {
        // SAFETY: the packet issuer retained the complete admitted suffix.
        let (len, spare) = unsafe { self.spare_parts() };
        // SAFETY: the same admitted suffix is disjoint from every part.
        *len += unsafe { copy(spare, parts) };
        Ok(())
    }
}

unsafe fn copy<const N: usize>(spare: &mut [MaybeUninit<u8>], parts: [&[u8]; N]) -> usize {
    let mut target = spare.as_mut_ptr().cast::<u8>();
    let mut added = 0;
    for part in parts {
        // SAFETY: each partial sum lies in the caller's admitted, disjoint extent.
        unsafe {
            ptr::copy_nonoverlapping(part.as_ptr(), target, part.len());
            target = target.add(part.len());
        }
        added += part.len();
    }
    added
}
