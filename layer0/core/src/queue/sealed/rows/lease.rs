use crate::queue;
use o3::proof::region;
use std::{marker, mem};

/// the one right to a field
pub struct Lease<'d, F>(pub(in crate::queue::sealed) marker::PhantomData<region::Sprout<'d, F>>);

impl<'d, F: queue::Field> Lease<'d, F> {
    pub fn lane<T, S: Iterator<Item = T>>(
        self,
        rows: &'d mut [mem::MaybeUninit<T>],
        source: S,
    ) -> (queue::Lane<'d, F, T>, queue::Loans<'d, F, T, S>) {
        use crate::queue::sealed::rows::MASK;
        use std::ptr::NonNull;
        const { assert!(size_of::<T>() != 0) }
        let count = rows.len();
        let base = NonNull::from(rows).cast::<T>();
        let end = base.as_ptr().wrapping_add(count).addr() as u64;
        if end > MASK || count > u32::MAX as usize {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("{count} rows up to {end:x}"));
        }
        let field = marker::PhantomData;
        let rest = 0..count;
        let loans = queue::Loans {
            base: base.cast(),
            rest,
            source,
            field,
        };
        (queue::Lane { base, count, field }, loans)
    }
}

const _: () = assert!(size_of::<Lease<'_, ()>>() == 0);
