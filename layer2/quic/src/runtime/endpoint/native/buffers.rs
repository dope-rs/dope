use crate::runtime::mux::handler::writable;
use o3::mem::{self, slot};
use std::net::SocketAddr;

type Entry<'slot, Q> = slot::Occupied<'slot, (SocketAddr, Q), (), slot::Tagged>;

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
    ) -> Option<slot::Vacant<'_, (SocketAddr, Q), (), slot::Tagged>> {
        let vacant = self.entry.vacant();
        if vacant.is_none() {
            W::exchange(&mut self.interest, writable::Receipt::Ready);
        }
        vacant
    }

    pub(in crate::runtime::endpoint) fn front(&mut self) -> Option<(Entry<'_, Q>, &mut W::State)> {
        Some((self.entry.occupied()?, &mut self.interest))
    }

    pub(in crate::runtime::endpoint) fn clear(&mut self) {
        if let Some(entry) = self.entry.occupied() {
            entry.clear();
        }
        W::exchange(&mut self.interest, writable::Receipt::Idle);
    }
}
