use dope_core::driver::route::Identity;
use o3::{base::cell::region, mem::slot};
use std::mem::MaybeUninit;

use crate::client::port::{self, Slot};
use crate::network::conn::egress::credit;

pub(super) fn fields<'a, 'd, B, ID: Identity, K: Copy>(
    slot: &'a mut Slot<'_, '_, 'd, B, ID, K>,
) -> (
    &'a (B, MaybeUninit<K>),
    &'a mut region::Token<region::Identity<'d>>,
) {
    let node = slot.queue.pool.store.node(slot.index);
    let value = slot.token.borrow(&node.cell).value.as_ptr();
    // SAFETY: only this Slot can publish or recycle its initialized, unlinked node.
    (unsafe { &*value }, slot.token)
}

pub(super) fn finish<B, ID: Identity, K: Copy>(slot: &Slot<'_, '_, '_, B, ID, K>) {
    // SAFETY: Publishing pins this generation's initialized publication until this wake.
    let ready = unsafe { slot.entry.publication() }.ready;
    slot.entry.state.set(port::raw::State::Active);
    ready.wake();
}

pub(super) fn cancel<'a, B, ID: Identity, K: Copy>(
    slot: &'a mut Slot<'_, '_, '_, B, ID, K>,
) -> slot::Occupied<'a, (B, MaybeUninit<K>)> {
    let node = slot.queue.pool.store.node(slot.index);
    node.release(
        slot.queue,
        slot.index,
        credit::Lane::new(slot.queue).account(),
        slot.token,
    );
    finish(slot);
    // SAFETY: recycling this slot's node changes its free link; the token still owns its value.
    unsafe {
        slot::raw::Init::assume_init(slot::Vacant::new(
            &mut slot.token.borrow_mut(&node.cell).value,
        ))
    }
}
