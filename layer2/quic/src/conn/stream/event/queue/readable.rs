use o3::depot::arena::slab::key;

use crate::conn::stream::event::queue;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::conn) struct Handle(pub(super) key::Handle<queue::Domain, { u32::MAX }, true>);
