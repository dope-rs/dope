use o3::depot::{arena::slab::key, queue::links};

use crate::conn::stream::event::queue;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::conn) struct Handle(
    pub(super) key::Handle<queue::Domain, { u32::MAX }, links::Index>,
);
