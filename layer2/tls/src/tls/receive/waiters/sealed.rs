use crate::tls::{
    SendPool,
    endpoint::ReceivePool,
    receive::waiters::{Queue, Vacant},
};
use dope::core::driver::{receive::credit, route, schedule::maint};
use dope::manifold::network::wire::receive::reserve::Resource;
use o3::{depot::queue::links, mem::slot};
use std::{num::NonZero, ops::ControlFlow};

pub(in crate::tls) fn retry_ready<'d, ID: route::Identity>(
    queue: &mut Queue<'d, ID>,
    recv: &impl ReceivePool,
    send: &SendPool,
    work: maint::Work<'_, 'd>,
) -> ControlFlow<()> {
    let Some((endpoint, index)) = queue.ready(recv, send) else {
        return ControlFlow::Continue(());
    };
    let Some(_permit) = work.permit() else {
        return ControlFlow::Break(());
    };
    // SAFETY: the exclusive queue loan keeps the selected head linked.
    unsafe { unlink_front(queue, endpoint, index) }
        .into_inner()
        .retry();
    ControlFlow::Continue(())
}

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
    let (endpoint, index) = queue.front(kind)?;
    // SAFETY: this is the selected front of the exclusively borrowed queue.
    Some(unsafe { unlink_front(queue, endpoint, index) })
}

unsafe fn unlink_front<'a, 'd, ID: route::Identity>(
    queue: &'a mut Queue<'d, ID>,
    endpoint: NonZero<u32>,
    index: links::Index,
) -> slot::Occupied<'a, credit::Held<'d, ID>> {
    // SAFETY: the linked front contains one initialized credit. Unlinking
    // under the exclusive loan transfers its sole destructor.
    unsafe {
        let node = queue.waiters.get_unchecked(index.get());
        node.hook.unlink_front(&queue.waiters, endpoint, index);
        slot::raw::Vacant::new(&mut *node.value.get()).assume_init()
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
