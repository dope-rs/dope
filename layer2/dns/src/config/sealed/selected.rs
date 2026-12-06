use std::{marker::PhantomData, mem, net, ptr::NonNull};

use crate::{
    config::sealed::{Configured, Row},
    storage::queries::index,
};

/// Selects an initialized row while borrowing its complete immutable cycle.
#[derive(Clone, Copy)]
pub(crate) struct Selected<'s> {
    pub(super) row: NonNull<Row>,
    pub(super) cycle: PhantomData<&'s Configured>,
}

const _: () = {
    assert!(mem::size_of::<Selected<'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Selected<'static>>>() == mem::size_of::<usize>());
};

impl<'s> Selected<'s> {
    const fn row(self) -> &'s Row {
        // SAFETY: first and next retain the complete nonempty slice's provenance.
        unsafe { self.row.as_ref() }
    }

    pub(crate) const fn index(self) -> index::Server {
        self.row().index
    }

    pub(crate) const fn address(self) -> net::SocketAddr {
        self.row().address
    }

    pub(crate) fn next(self) -> Self {
        let stride = isize::from(self.row().next);
        // SAFETY: every nonterminal row advances by one. The terminal row
        // returns to the first. The immutable loan keeps the cycle in place.
        Self {
            row: unsafe { self.row.offset(stride) },
            cycle: self.cycle,
        }
    }
}
