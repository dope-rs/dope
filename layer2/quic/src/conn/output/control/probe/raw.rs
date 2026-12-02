use crate::conn::output::control::probe::storage;
use crate::conn::output::control::{self, probe};
use crate::conn::wire::path;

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
    *sent = if bytes < crate::proto::recovery::pmtud::BASE_PMTU as usize
        || matches!(sent, probe::Sent::Short)
    {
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

impl control::Pending {
    pub(in crate::conn) fn cancel_probe(&mut self, data: [u8; 8]) -> bool {
        let owner = &mut self.probe.challenges;
        let Some((index, challenge)) = owner.iter().enumerate().find(|(_, item)| item.data == data)
        else {
            return false;
        };
        if challenge.path.is_some() {
            return false;
        }
        let mut control = challenge.control;
        // SAFETY: this unchanged owner supplied the initialized index.
        unsafe { storage::raw::remove::<_, _, false>(owner, index) };
        self.storage.remove(&mut control);
        true
    }

    pub(in crate::conn) fn abandon_path(&mut self, path: path::Key) {
        let owner = &mut self.probe.challenges;
        let mut end = owner.len();
        while end != 0 {
            // Removal only moves entries at or after the selected index.
            let prefix = unsafe { owner.get_unchecked(..end) };
            let Some(index) = prefix.iter().rposition(|item| item.path == Some(path)) else {
                break;
            };
            let mut control = unsafe { prefix.get_unchecked(index) }.control;
            unsafe { storage::raw::remove::<_, _, false>(owner, index) };
            self.storage.remove(&mut control);
            end = index;
        }
    }
}

const _: () = assert!(crate::conn::MAX_PATH_TOKENS <= u8::MAX as usize);
