use crate::tls::receive::waiters::{Queue, Vacant};
use dope::core::driver::{receive::credit, route};
use dope::manifold::network::wire::receive::reserve::Resource;
use o3::{depot::queue::links, mem::slot};

pub(super) fn push<'d, ID: route::Identity>(slot: Vacant<'_, 'd, ID>, held: credit::Held<'d, ID>) {
    // SAFETY: the consumed vacancy retains this exact block, detached node and lane.
    // Initialize the credit before publishing the hook.
    unsafe {
        (*slot.node.value.get()).write(held);
        slot.node
            .hook
            .push::<false, _>(&slot.queue.waiters, slot.endpoint, slot.index);
    }
}

pub(super) fn pop<'a, 'd, ID: route::Identity>(
    queue: &'a mut Queue<'d, ID>,
    kind: Resource,
) -> Option<slot::Occupied<'a, credit::Held<'d, ID>>> {
    let (endpoint, head) = queue.lane(kind);
    let index = head.first()?;
    // SAFETY: the head identifies an initialized credit in this exact block.
    // Unlinking under the exclusive loan transfers its sole destructor.
    unsafe {
        let node = queue.waiters.get_unchecked(index.get());
        node.hook.unlink_front(&queue.waiters, endpoint, index);
        Some(slot::raw::Vacant::new(&mut *node.value.get()).assume_init())
    }
}

pub(super) fn remove<'a, 'd, ID: route::Identity>(
    queue: &'a mut Queue<'d, ID>,
    target: credit::Id<'d, ID>,
) -> Option<slot::Occupied<'a, credit::Held<'d, ID>>> {
    let index = links::Index::from(target.slot().index());
    let node = queue.waiters.get(index.get())?;
    if !node.hook.is_linked(index) {
        return None;
    }
    // SAFETY: membership owns an initialized credit. Only the exact operation
    // can unlink it and transfer destruction under the exclusive queue loan.
    unsafe {
        if (*node.value.get()).assume_init_ref().id() != target {
            return None;
        }
        node.hook.unlink(&queue.waiters, index);
        Some(slot::raw::Vacant::new(&mut *node.value.get()).assume_init())
    }
}
