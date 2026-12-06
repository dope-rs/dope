use crate::store::change::entry::Update;

pub(super) mod rows;

pub(super) fn stage(
    scratch: &mut Vec<libc::kevent>,
    updates: impl Iterator<Item = Update>,
) -> usize {
    scratch.clear();
    let mut count = 0;
    let mut first = usize::MAX;
    for (cell, update) in scratch.spare_capacity_mut().iter_mut().zip(updates) {
        cell.write(update.native());
        if update.flags & libc::EV_DELETE != 0 {
            first = first.min(count);
        }
        count += 1;
    }
    // SAFETY: every successive cell up to count was initialized in this same allocation.
    unsafe { scratch.set_len(count) };
    first
}
