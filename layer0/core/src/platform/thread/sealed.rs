use std::mem;

use crate::platform::thread;
use crate::platform::thread::{Finished, Group};

pub(super) fn finish<T, O, P>(group: &mut Group<T, O, P>) -> Finished<T, O, P> {
    // SAFETY: start published one handle per prefix entry; join all of them
    // before destroying any suffix input or handing back the first output.
    unsafe { thread::raw::reclaim(group) };
    group.started = 0;
    Finished {
        slots: mem::take(&mut group.slots).into_iter(),
    }
}
