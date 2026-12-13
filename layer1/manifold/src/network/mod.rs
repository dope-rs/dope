pub mod client;
pub mod conn;
pub mod datagram;
pub mod listener;
pub mod wire;

use crate::{Row, Setup, route};
use conn::pool::recv::{self, input, storage::tail};
use dope_core::{
    driver::{
        route::Identity,
        schedule::ready::{
            self,
            wake::{Address, store},
        },
    },
    executor::root,
    io::socket,
};
use o3::depot::arena::slab::sibling;
use std::{cell::Cell, task::Poll};
use wire::receive::{Policy, reserve::Kind};

type Owned<'d> = (socket::raw::Stream<'d>, ready::Target<'d>);

const MAX: u32 = route::SLOT_MASK as u32;
type Path<ID> = ((<ID as Identity>::Path, ()), ());
type Physical<'d, ID> = sibling::Key<'d, Path<ID>, MAX>;
type Shared<'d, ID, T = ()> = sibling::Shared<'d, Path<ID>, MAX, T>;

type Store<W, M> = <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as Kind<W>>::Store<
    <M as input::Mode<W>>::Storage,
>;
type Tail<'w, 'd, ID, W, M> =
    <<M as input::Mode<W>>::Kind as input::Kind<W>>::Tail<'w, 'd, <ID as Identity>::Path>;
type Resident<'w, 'd, ID, W, S, M, C = (), N = Setup<'d>> =
    tail::Table<'d, Row<'w, 'd, ID, W, S, N>, ID, Tail<'w, 'd, ID, W, M>, Store<W, M>, C>;
type Slot<'a, 'w, 'd, ID, W, S, M, N = Setup<'d>> =
    tail::Slot<'a, Row<'w, 'd, ID, W, S, N>, ID, Tail<'w, 'd, ID, W, M>>;
type Receive<'a, 'd, ID, W, M, C = ()> = recv::Borrow<'a, 'd, ID, Store<W, M>, C>;

pub struct Signal<'d, E> {
    error: Cell<Option<E>>,
    wake: store::Slot<'d>,
}

impl<E: Copy> Default for Signal<'_, E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'d, E: Copy> Signal<'d, E> {
    const fn new() -> Self {
        Self {
            error: Cell::new(None),
            wake: store::Slot::empty(),
        }
    }

    pub fn split(&mut self) -> (&Self, Wait<'_, 'd, E>) {
        (self, Wait(self))
    }

    pub fn record(&self, cause: E) {
        if self.error.get().is_none() {
            self.error.set(Some(cause));
            self.wake.wake_once();
        }
    }

    pub fn error(&self) -> Option<E> {
        self.error.get()
    }
}

#[must_use]
pub struct Wait<'a, 'd, E>(&'a Signal<'d, E>);

impl<'d, E: Copy> Wait<'_, 'd, E> {
    pub fn poll(&mut self, wake: Address<'d>) -> Poll<E> {
        match self.0.error() {
            Some(cause) => Poll::Ready(cause),
            None => {
                self.0.wake.set(wake);
                Poll::Pending
            }
        }
    }
}

impl<'d, E: Copy> root::Root<'d> for Wait<'_, 'd, E> {
    type Output = E;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<E> {
        let (root, target, _, _) = context.into_parts();
        root.get_mut().poll(Address::from(target))
    }
}

impl<E> Drop for Wait<'_, '_, E> {
    fn drop(&mut self) {
        self.0.wake.clear();
    }
}
