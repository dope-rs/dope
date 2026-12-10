use crate::network::conn::setup::Native;
use crate::network::{
    conn::slot::types::Control,
    listener::writer::timers::{Entry, Schedule},
    wire,
};
use dope_core::driver::route::Identity;

pub(super) fn entry<'a, 'd, ID: Identity>(
    owner: &'a mut Schedule<'d, ID>,
    source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
) -> Entry<'a, 'd, ID> {
    // SAFETY: the listener lends controls from the allocating slab and clears a
    // timer before releasing its connection to that slab for reuse.
    unsafe { owner.roots.entry(source) }
}
