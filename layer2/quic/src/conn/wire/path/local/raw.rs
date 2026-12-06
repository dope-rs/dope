use crate::conn::{
    self,
    wire::path::local::{Phase, State},
};
use o3::depot::array::Index;

/// # Safety
/// The same, exclusively held packet successfully encoded this live CID slot.
/// Its generation and initialized value remain valid until publication.
pub(in crate::conn) unsafe fn publish(
    state: &mut State,
    index: Index<{ conn::MAX_ACTIVE_CONNECTION_IDS }>,
) {
    let cid = unsafe { index.get_mut(&mut state.cids.slots).cid.project_mut() };
    if cid.phase == Phase::Awaiting {
        cid.phase = Phase::Available;
    }
    state.cids.largest_sent = state.cids.largest_sent.max(cid.sequence);
}
