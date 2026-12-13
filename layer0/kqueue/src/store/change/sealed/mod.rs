use crate::store::change::entry::Update;
use o3::alloc;

pub(super) mod rows;

pub(super) fn stage(
    scratch: &mut Vec<libc::kevent>,
    mut updates: impl Iterator<Item = Update>,
) -> usize {
    scratch.clear();
    let mut first = usize::MAX;
    while let Some(cell) = alloc::raw::Vacant::spare(scratch) {
        let Some(update) = updates.next() else { break };
        cell.insert(update.native());
        if update.flags & libc::EV_DELETE != 0 {
            first = first.min(scratch.len() - 1);
        }
    }
    first
}
