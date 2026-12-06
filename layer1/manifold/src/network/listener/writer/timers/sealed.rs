use crate::network::{
    conn::slot::types::Control,
    listener::writer::timers::{Entry, Schedule},
    wire,
};
use dope_core::driver::route::Identity;

pub(super) fn entry<'a, 'd, ID: Identity>(
    owner: &'a mut Schedule<'d, ID>,
    source: &Control<'_, 'd, ID, impl wire::Spec>,
) -> Entry<'a, 'd, ID> {
    // SAFETY: the listener lends controls from the same slab whose capacity allocated the table.
    unsafe { owner.roots.entry(source) }
}
