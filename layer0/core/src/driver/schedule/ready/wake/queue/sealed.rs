use o3::depot::{self, capacity, queue::resident};

use crate::driver::schedule::ready::{self, wake::queue::Queue};

pub(super) fn lane<'a, 'd>(
    source: depot::raw::Proof<(&'a Queue<'d>, usize), capacity::Physical>,
) -> (
    &'a Queue<'d>,
    resident::Lane<'a, resident::Lanes<ready::Retained<'d>>>,
) {
    let (queue, index) = source.into_inner();
    // SAFETY: the queue owns these same lanes and their extent is immutable.
    let lane = resident::raw::View::lane(unsafe { depot::raw::Proof::new((&queue.inner, index)) });
    (queue, lane)
}
