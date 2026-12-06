use crate::process::runtime::sealed::{Message, Parents};

/// # Safety
/// The worker index belongs to this registered slice, whose endpoints remain live.
pub(super) unsafe fn receive<I, E, X>(parents: Parents<'_, I, E, X>, index: usize) -> Message {
    // SAFETY: the native ready slot came from exactly this slice after the prefix.
    let parent = unsafe { parents.get_unchecked(index) }.parent();
    // SAFETY: the registration still borrows this worker's endpoint.
    let event = unsafe { parent.main.project() }.recv();
    (parent.cpu, event)
}
