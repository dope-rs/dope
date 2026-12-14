use crate::store::change::entry::Update;
use o3::alloc;

pub(super) mod rows;

pub(super) fn stage<const SPLIT: bool>(
    scratch: &mut Vec<libc::kevent>,
    mut updates: impl Iterator<Item = Update>,
) -> usize {
    scratch.clear();
    let mut deletes = 0;
    while let Some(cell) = alloc::raw::Vacant::spare(scratch) {
        let Some(update) = updates.next() else { break };
        cell.insert(update.native());
        if SPLIT && update.flags & libc::EV_DELETE != 0 {
            let last = scratch.len() - 1;
            if last != deletes {
                scratch.swap(last, deletes);
            }
            deletes += 1;
        }
    }
    deletes
}
