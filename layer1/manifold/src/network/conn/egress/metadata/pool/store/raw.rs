use std::mem::MaybeUninit;

use dope_core::io::transfer;
use dope_net::link::egress::{Geometry, data::position};

use crate::network::conn::egress::metadata::pool::store::index::Index;

#[repr(C)]
pub(crate) struct Cell<'d, T, K: Copy, P: position::State> {
    pub(crate) value: MaybeUninit<(T, MaybeUninit<K>)>,
    pub(crate) position: MaybeUninit<P>,
    geometry: MaybeUninit<Geometry>,
    pub(crate) next: Option<Index<'d>>,
    pub(crate) remaining: transfer::Len,
}

impl<T, K: Copy, P: position::State> Unpin for Cell<'_, T, K, P> {}

impl<'d, T, K: Copy, P: position::State> Cell<'d, T, K, P> {
    pub(super) const fn vacant(next: Option<Index<'d>>) -> Self {
        Self {
            value: MaybeUninit::uninit(),
            position: MaybeUninit::uninit(),
            geometry: MaybeUninit::uninit(),
            next,
            remaining: transfer::Len::ZERO,
        }
    }

    pub(crate) fn initialize(&mut self, geometry: Geometry) {
        self.position.write(P::default());
        self.geometry.write(geometry);
        self.next = None;
    }

    /// # Safety
    /// This slot holds the initialized payload described by `geometry`.
    pub(crate) unsafe fn retain(&mut self, geometry: Geometry) {
        self.initialize(geometry);
        self.remaining = transfer::Len::from_nonzero(geometry.wire());
    }

    /// # Safety
    /// This reservation has been initialized with its payload geometry.
    pub(crate) unsafe fn geometry(&self) -> Geometry {
        unsafe { self.geometry.assume_init() }
    }

    /// # Safety
    /// The slot owns the initialized, entirely unsent payload and its geometry.
    pub(crate) unsafe fn publish(&mut self) {
        self.remaining = transfer::Len::from_nonzero(unsafe { self.geometry() }.wire());
    }
}

impl<T, P: position::State> Cell<'_, T, (), P> {
    pub(crate) fn insert(&mut self, value: T, geometry: Geometry) {
        self.value.write((value, MaybeUninit::new(())));
        // SAFETY: the admitted payload and its unit tag now occupy this slot.
        unsafe { self.retain(geometry) };
    }
}

impl<T, K: Copy, P: position::State> Drop for super::Slab<'_, T, K, P> {
    fn drop(&mut self) {
        for node in &mut *self.nodes {
            let cell = node.cell.get_mut();
            if !cell.remaining.is_zero() {
                // SAFETY: the slab owns the initialized payloads with a positive suffix.
                unsafe { cell.value.assume_init_drop() };
            }
        }
    }
}
