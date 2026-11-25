use std::{cell, mem};

use dope_core::driver::route::{Identity, KeyTag};

use crate::network::connection::pool;

pub(in crate::network::connection::pool::pending) struct Node<'d, ID: Identity> {
    pub(in crate::network::connection::pool::pending) next: cell::Cell<Next<'d, ID>>,
    pub(in crate::network::connection::pool::pending) state: cell::Cell<State>,
    pub(in crate::network::connection::pool::pending) capacity: cell::Cell<bool>,
}

#[derive(Clone, Copy)]
pub(in crate::network::connection::pool::pending) enum Next<'d, ID: Identity> {
    End,
    Slot(pool::raw::Physical<'d, ID>),
}

#[derive(Clone, Copy)]
pub(in crate::network::connection::pool::pending) enum State {
    Idle,
    Queued,
    Claimed,
    Awakened,
}

impl<'d, ID: Identity> Default for Node<'d, ID> {
    fn default() -> Self {
        Self {
            next: cell::Cell::new(Next::End),
            state: cell::Cell::new(State::Idle),
            capacity: cell::Cell::new(false),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Next<'static, KeyTag<0>>>() == mem::size_of::<u32>());
    assert!(mem::size_of::<State>() == 1);
    assert!(mem::size_of::<Node<'static, KeyTag<0>>>() == mem::size_of::<u64>());
};
