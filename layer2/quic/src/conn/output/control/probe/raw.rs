use crate::conn;
use crate::conn::output::control::probe;
use crate::conn::output::control::probe::storage;
use crate::proto::recovery::pmtud;

/// # Safety
/// This packet retains the unchanged ready challenge at index.
pub(in crate::conn::output::control) unsafe fn challenge(
    state: &mut probe::State,
    index: probe::Position,
    bytes: usize,
) {
    let entry = unsafe {
        state
            .challenges
            .values
            .get_unchecked_mut(usize::from(index.0))
    };
    let sent = &mut entry.sent;
    *sent = if bytes < pmtud::BASE_PMTU as usize || matches!(sent, probe::Sent::Short) {
        probe::Sent::Short
    } else {
        probe::Sent::Expanded
    };
}

/// # Safety
/// The original ready response index includes all preceding compactions.
pub(in crate::conn::output::control) unsafe fn response(
    state: &mut probe::State,
    index: probe::Position,
) -> Option<probe::Relocated> {
    let last = state.response_controls.ready.get() - 1;
    let moved = (last != usize::from(index.0)).then_some(probe::Relocated {
        from: probe::Position(last as u8),
        to: index,
    });
    unsafe {
        storage::raw::remove::<_, _, true>(&mut state.response_controls, usize::from(index.0))
    };
    moved
}

const _: () = assert!(conn::MAX_PATH_TOKENS <= u8::MAX as usize);
