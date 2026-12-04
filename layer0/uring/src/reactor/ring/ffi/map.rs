use std::{mem, num, ptr, sync::atomic};

use dope_sys::ring::layout::{Layout, Region};
use o3::base::num::bounded;

use crate::{
    Backend, Mapping,
    reactor::{ring::map, sq},
};

#[derive(Debug)]
pub(crate) struct Map {
    address: ptr::NonNull<libc::c_void>,
    len: num::NonZero<usize>,
}

impl Map {
    pub(crate) fn new(region: Region, len: num::NonZero<usize>) -> Result<Self, map::Open> {
        let address = Backend::try_map::<0>(len).map_err(|code| {
            map::Open::Failure(Mapping::Syscall {
                region,
                len,
                code: code.into(),
            })
        })?;
        let Some(address) = ptr::NonNull::new(address) else {
            let failure = Mapping::Null { region, len };
            // SAFETY: mmap returned this live mapping with the exact length.
            return match unsafe { Backend::try_unmap(address, len) } {
                Ok(()) => Err(map::Open::Failure(failure)),
                Err(code) => Err(map::Open::Cleanup {
                    failure,
                    unmap: map::Unmap::new(address, len, code),
                }),
            };
        };
        Ok(Self { address, len })
    }

    pub(crate) fn address(&self) -> u64 {
        const { assert!(usize::BITS <= u64::BITS) };
        self.address.as_ptr() as usize as u64
    }

    pub(in crate::reactor::ring) fn extent<T>(
        region: Region,
        offset: u32,
        entries: num::NonZero<u32>,
    ) -> Result<num::NonZero<usize>, Layout> {
        const { assert!(mem::size_of::<T>() > 0) };
        let stride = num::NonZero::<usize>::MIN.saturating_add(mem::size_of::<T>() - 1);
        let width = num::NonZero::<usize>::MIN.saturating_add(entries.get() as usize - 1);
        width
            .checked_mul(stride)
            .and_then(|bytes| bytes.checked_add(offset as usize))
            .ok_or_else(|| Layout::Overflow {
                region,
                offset: bounded::raw::U32::clamp(offset as usize),
                entries: bounded::raw::U32::clamp(entries.get() as usize),
                stride: Self::size(stride.get()),
            })
    }

    fn size(value: usize) -> bounded::U64<0, { u64::MAX }> {
        const { assert!(usize::BITS <= u64::BITS) };
        bounded::U64::clamp(value as u64)
    }

    pub(in crate::reactor::ring) fn at<T>(
        &self,
        region: Region,
        offset: u32,
        count: num::NonZero<u32>,
    ) -> Result<ptr::NonNull<T>, Layout> {
        let end = Self::extent::<T>(region, offset, count)?.get();
        let start = offset as usize;
        let align = mem::align_of::<T>();
        if !start.is_multiple_of(align) || end > self.len.get() {
            return Err(Layout::Offset {
                region,
                offset: bounded::raw::U32::clamp(start),
                bytes: Self::size(end - start),
                maximum: Self::size(self.len.get()),
                alignment: Self::size(align),
            });
        }
        // SAFETY: the nonempty field lies in this mapping, aligned to its ABI type.
        Ok(unsafe { self.address.cast::<u8>().add(start).cast::<T>() })
    }

    pub(in crate::reactor::ring) fn indices(
        &self,
        region: Region,
        head: u32,
        tail: u32,
    ) -> Result<[ptr::NonNull<atomic::AtomicU32>; 2], Layout> {
        Ok([
            self.at(region, head, num::NonZero::<u32>::MIN)?,
            self.at(region, tail, num::NonZero::<u32>::MIN)?,
        ])
    }

    pub(in crate::reactor::ring) fn sqes(&self) -> ptr::NonNull<sq::Entry> {
        self.address.cast()
    }

    pub(crate) fn into_region(self) -> map::Region {
        map::Region::new(self.address.as_ptr(), self.len)
    }

    pub(crate) fn release(region: map::Region) -> Result<(), map::Unmap> {
        // SAFETY: Unmap owns this complete live mmap region until success.
        match unsafe { Backend::try_unmap(region.address(), region.len()) } {
            Ok(()) => Ok(()),
            Err(code) => Err(map::Unmap::new(region.address(), region.len(), code)),
        }
    }
}
