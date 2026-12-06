use crate::runtime::mux::handler::writable;
use o3::{buffer, mem};
use std::net::SocketAddr;

pub(in crate::runtime::endpoint) struct Entry<'slot, Q>(
    pub(in crate::runtime::endpoint) mem::raw::Occupied<'slot, (SocketAddr, Q)>,
);

pub(in crate::runtime::endpoint) struct Pending<Q, W: writable::Interest> {
    entry: mem::raw::Storage<(SocketAddr, Q)>,
    interest: W::State,
}

impl<Q, W: writable::Interest> Pending<Q, W> {
    pub(in crate::runtime::endpoint) const fn new() -> Self {
        Self {
            entry: mem::raw::Storage::new(()),
            interest: W::EMPTY,
        }
    }

    pub(in crate::runtime::endpoint) const fn is_some(&self) -> bool {
        self.entry.get().is_some()
    }

    pub(in crate::runtime::endpoint) fn vacant(
        &mut self,
    ) -> Option<mem::raw::Vacant<'_, (SocketAddr, Q)>> {
        let vacant = self.entry.vacant();
        if vacant.is_none() {
            W::exchange(&mut self.interest, writable::Receipt::Ready);
        }
        vacant
    }

    pub(in crate::runtime::endpoint) fn front(&mut self) -> Option<(Entry<'_, Q>, &mut W::State)> {
        Some((Entry(self.entry.occupied()?), &mut self.interest))
    }

    pub(in crate::runtime::endpoint) fn clear(&mut self) {
        if let Some(entry) = self.entry.occupied() {
            entry.clear();
        }
        W::exchange(&mut self.interest, writable::Receipt::Idle);
    }
}

impl<Q: AsRef<[u8]>> AsRef<[u8]> for Entry<'_, Q> {
    fn as_ref(&self) -> &[u8] {
        self.0.get().1.as_ref()
    }
}

impl<Q: buffer::Residency> buffer::Residency for Entry<'_, Q> {
    fn resident(&self) -> usize {
        self.0.get().1.resident()
    }
}
