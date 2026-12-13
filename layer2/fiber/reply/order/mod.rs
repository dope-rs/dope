//! Protocol ordering exposed by reply arenas.

use crate::reply::{retain::Wake, store};
use o3::{depot::queue::pool::fair::credit, mem::Return};
use std::mem::{forget, replace};

mod depth;
pub use depth::Depth;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum State {
    Linked,
    Detached,
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum Front {
    Empty,
    Open,
    Denied,
    Detached,
}

pub(in crate::reply) struct Slot<'a, 's, 'd, E, K> {
    pub(in crate::reply) front: credit::Bound<'a, 's, 'd, K, Wake<'d>>,
    pub(in crate::reply) state: &'a mut store::State<'d, E>,
}

impl<'a, 's, 'd, E, K> Slot<'a, 's, 'd, E, K> {
    pub(in crate::reply) fn close(self, end: store::End<E>) -> Removed<'a, 's, 'd, K> {
        forget(replace(&mut self.state.end, end));
        Removed::pop(self.front, Some(&mut self.state.signal))
    }
}

#[must_use]
pub struct Removed<'a, 's, 'd, K> {
    depth: Depth,
    tag: Option<K>,
    after: After<'a, 's, 'd>,
}

enum After<'a, 's, 'd> {
    Wake(&'a mut store::Signal<'d>),
    Retire(credit::Retiring<'s, credit::Header<'d, Wake<'d>>>),
    Done,
}

impl<'a, 's, 'd, K> Removed<'a, 's, 'd, K> {
    pub(in crate::reply) fn pop(
        front: credit::Bound<'a, 's, 'd, K, Wake<'d>>,
        signal: Option<&'a mut store::Signal<'d>>,
    ) -> Self {
        let (depth, tag, parked) = front.pop();
        let after = match parked {
            Some(held) => After::Retire(held),
            None => signal.map_or(After::Done, After::Wake),
        };
        Self {
            depth: Depth(depth),
            tag,
            after,
        }
    }

    pub fn take_tag(&mut self) -> Option<K> {
        self.tag.take()
    }
}

impl<K> From<Removed<'_, '_, '_, K>> for Depth {
    fn from(removed: Removed<'_, '_, '_, K>) -> Self {
        removed.depth
    }
}

impl<K> Drop for Removed<'_, '_, '_, K> {
    fn drop(&mut self) {
        drop(self.tag.take());
        match replace(&mut self.after, After::Done) {
            After::Wake(signal) => signal.notify(),
            After::Retire(held) => {
                let wake = held.key().data();
                held.defer();
                wake.return_item(());
            }
            After::Done => {}
        }
    }
}
