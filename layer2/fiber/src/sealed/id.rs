use std::{cell, num};

thread_local! {
    static NEXT: cell::Cell<num::NonZeroU32> = const { cell::Cell::new(num::NonZeroU32::MIN) };
}

/// the number of a port, never reused on its thread
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Id(num::NonZeroU32);

impl Id {
    pub(crate) fn next() -> Self {
        let id = NEXT.get();
        let Some(next) = id.checked_add(1) else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("port {id}"))
        };
        NEXT.set(next);
        Self(id)
    }
}
