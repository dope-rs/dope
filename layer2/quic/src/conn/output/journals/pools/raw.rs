use crate::conn::output::control::revision;
use crate::conn::output::journals::{self, pools::Pools, stack};
use crate::conn::stream::state::transmit::log::NodeTag;
use o3::depot::arena::slab::key;
use std::mem::MaybeUninit;

/// # Safety
/// The original table admitted these frozen carriers and retains both owners.
/// Each carrier is inserted once, before this packet's publication.
pub(in crate::conn) unsafe fn push_stream(
    pools: &mut Pools,
    packet: &mut journals::Packet,
    key: key::Handle<NodeTag>,
) {
    unsafe { push(&mut pools.streams, &mut packet.carriers.streams, key) };
}

/// # Safety
/// The original table admitted this frozen control carrier in the same packet.
pub(in crate::conn::output) unsafe fn push_control(
    pools: &mut Pools,
    packet: &mut journals::Packet,
    key: revision::Key,
) {
    unsafe { push(&mut pools.controls, &mut packet.carriers.controls, key) };
}

unsafe fn push<T: Copy, Tag>(
    slab: &mut stack::raw::Slab<T, Tag>,
    head: &mut stack::Head<Tag>,
    value: T,
) {
    let state = slab.block.state_mut();
    let index = if state.free == u16::MAX {
        state.live
    } else {
        state.free
    };
    let pointer = unsafe { slab.block.as_mut_ptr().add(usize::from(index)) };
    let state = slab.block.state_mut();
    if state.free != u16::MAX {
        state.free = unsafe { (*pointer).assume_init_ref().next };
    }
    unsafe {
        pointer.write(MaybeUninit::new(stack::raw::Node {
            value,
            next: head.index,
        }))
    };
    head.index = index;
    state.live += 1;
}
