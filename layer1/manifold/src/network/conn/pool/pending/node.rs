use std::{cell, mem};

use dope_core::driver::route::{Identity, KeyTag};

use crate::network::conn::pool;

pub(in crate::network::conn::pool::pending) struct Node<'d, ID: Identity> {
    pub(in crate::network::conn::pool::pending) next: cell::Cell<Option<pool::Physical<'d, ID>>>,
    pub(in crate::network::conn::pool::pending) state: cell::Cell<State>,
    pub(in crate::network::conn::pool::pending) capacity: cell::Cell<bool>,
}

#[derive(Clone, Copy)]
pub(in crate::network::conn::pool::pending) enum State {
    Idle,
    Queued,
    Claimed,
    Awakened,
}

impl<ID: Identity> Default for Node<'_, ID> {
    fn default() -> Self {
        Self {
            next: cell::Cell::new(None),
            state: cell::Cell::new(State::Idle),
            capacity: cell::Cell::new(false),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Option<pool::Physical<'static, KeyTag<0>>>>() == mem::size_of::<u32>());
    assert!(mem::size_of::<State>() == 1);
    assert!(mem::size_of::<Node<'static, KeyTag<0>>>() == mem::size_of::<u64>());
};
