use std::{
    array,
    mem::{self, ManuallyDrop},
    num::NonZero,
    ptr,
};

use dope_core::{
    driver::route::{self, Identity, kind},
    io::{
        event::{Kind, batch::Flow, net::recv},
        recv::Lease,
    },
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::{batch, eof, mode, reserve};
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_test::harness::signals::{Gate, Progress as _};

pub struct Capture<'d> {
    pub(crate) done: Gate,
    buffered: Option<recv::Data<'d>>,
}

impl<'d> Capture<'d> {
    pub fn new(done: Gate) -> Self {
        Self {
            done,
            buffered: None,
        }
    }

    pub fn receive(&mut self, done: Kind<'d>) -> (Option<Kind<'d>>, bool) {
        match done {
            Kind::RecvData(done) => {
                assert_eq!(done.value().as_slice(), b"F");
                assert!(self.buffered.is_none());
                if done.flow() == Flow::More {
                    self.buffered = Some(done);
                    (None, false)
                } else {
                    (Some(Kind::RecvData(done)), true)
                }
            }
            Kind::RecvEof(done) => {
                let Some(original) = self.buffered.take() else {
                    return (Some(Kind::RecvEof(done)), false);
                };
                assert_eq!(done.flow(), Flow::Last);
                assert!(original.token().matches(done.token()));
                let (_, _, bytes) = original.into_parts();
                (Some(Kind::RecvData(with_value(done, bytes))), true)
            }
            done => (Some(done), false),
        }
    }
}

pub fn with_value<'d, T>(
    done: recv::Completion<'d>,
    value: T,
) -> recv::Completion<'d, route::Route, T> {
    #[repr(C)]
    struct Item<T> {
        flow: Flow,
        value: T,
    }

    #[repr(C)]
    struct Entry<'d, T> {
        target: route::Erased<'d, kind::Recv>,
        item: Item<T>,
    }

    const {
        assert!(
            mem::size_of::<Entry<'d, T>>()
                == mem::size_of::<recv::Completion<'d, route::Route, T>>()
        );
        assert!(
            mem::align_of::<Entry<'d, T>>()
                == mem::align_of::<recv::Completion<'d, route::Route, T>>()
        );
    }
    let (target, flow, ()) = done.into_parts();
    let entry = ManuallyDrop::new(Entry {
        target,
        item: Item { flow, value },
    });
    // SAFETY: Completion is transparent over repr(C) Entry(target, Item), and
    // Item is repr(C) (flow, value). The original native token/flow and valid T
    // initialize those exact fields; ManuallyDrop transfers T only once.
    unsafe {
        ptr::from_ref(&*entry)
            .cast::<recv::Completion<'d, route::Route, T>>()
            .read()
    }
}

#[derive(Clone)]
pub struct State {
    pub(crate) closed: Gate,
    pub(crate) dropped: Gate,
}

pub struct Wire;
pub struct Receive;

pub struct Items<'input> {
    items: array::IntoIter<&'input [u8], 2>,
    state: State,
}

// SAFETY: the array owns exactly two borrowed items and reports its remaining length.
unsafe impl<'input> receive::raw::Batch<'input> for Items<'input> {
    type Item = &'input [u8];
    const MAX_ITEMS: NonZero<usize> = NonZero::<usize>::MIN.saturating_add(1);

    fn len(&self) -> usize {
        self.items.len()
    }
    fn next(&mut self) -> Option<Self::Item> {
        self.items.next()
    }
}

// SAFETY: the policy's mandatory minimum capacity admits both items.
unsafe impl<'input> receive::raw::Producer<'input, Wire> for Items<'input> {
    fn produce(self, _: &batch::Capacity<'_, Wire>) -> Self {
        self
    }
}

impl Drop for Items<'_> {
    fn drop(&mut self) {
        assert_eq!(self.items.len(), 1, "second item was not dispatched");
        assert_eq!(
            self.state.closed.hits(),
            1,
            "actual Entry retired during first item"
        );
        assert_eq!(
            self.items.as_slice()[0],
            b"F",
            "backing outlives Entry retirement"
        );
        self.state.dropped.hit();
    }
}

impl receive::Policy<Wire> for Receive {
    type Batch<'a> = Items<'a>;
    type Cursor<'w, 'd>
        = dope_core::io::recv::Shared<'d>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

    fn process<'id, 'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Wire>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Wire>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> batch::Produced<'id, 'd, Self::Batch<'input>>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        assert_eq!(bytes, b"F");
        let output = capacity.produce(Items {
            items: [&*bytes, &*bytes].into_iter(),
            state: txn.into_wire().clone(),
        });
        drop(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        _: reserve::Transaction<'a, 'w, ID, Wire>,
        bytes: Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Option<Self::Cursor<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        let output = Some(bytes.into_shared());
        drop(end);
        output
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = State;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = State;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = State
    where
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Self;
    type Receive = Receive;
    type Send = send::Direct;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for State {
    fn try_open(&mut self) -> Result<Option<(State, ())>, open::Error<'w, Wire>> {
        Ok(Some((self.clone(), ())))
    }
}
