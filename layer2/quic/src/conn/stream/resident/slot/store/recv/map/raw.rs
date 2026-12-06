use crate::conn::scope::Access;
use crate::conn::stream::{
    Streams,
    event::queue::{self, readable},
    recv::credit,
    resident::slot,
    state::resident::scopes,
    state::{State, streams},
};
use crate::{
    conn::stream::resident::slot::store::recv::{
        self,
        map::{self, views},
    },
    stream,
    wire::{frame, ranges::plan},
};
use map::storage::Bound;
use o3::alloc::VecExt as _;
use o3::depot::arena::linked;
use o3::depot::{self, map::Entry};
use std::{mem, num::NonZero, ops};

use o3::depot::arena::linked::fifo;

/// # Safety
/// Nonempty append consumes exactly SEGMENTED claims from the original view owner.
/// Reused slots and reserves retain that same owner.
pub unsafe trait Queue<B: stream::Recv<Ready = Self>>: Default {
    type Input<'body>: AsRef<[u8]>;
    const SEGMENTED: bool;
    fn try_prepare<'body>(
        payload: stream::Payload<'body, stream::Projection<B>>,
    ) -> Result<Self::Input<'body>, stream::Capacity>;
    fn append<'a>(
        view: &mut views::Write<'a, '_, B>,
        input: Self::Input<'_>,
        reserve: &mut linked::raw::Reserve<
            map::Node<B>,
            &'a linked::raw::Store<map::Node<B>>,
            map::Tag,
        >,
    ) where
        B: 'a;
    fn clear(view: &mut views::Write<'_, '_, B>);
    fn try_reserve(&mut self, bytes: usize) -> Result<(), stream::Capacity>;
    fn push_back<'a>(
        view: &mut views::Write<'a, '_, B>,
        buffer: B,
        slot: linked::raw::Vacant<map::Node<B>, &'a linked::raw::Store<map::Node<B>>, map::Tag>,
        reserve: &mut linked::raw::Reserve<
            map::Node<B>,
            &'a linked::raw::Store<map::Node<B>>,
            map::Tag,
        >,
    ) where
        B: 'a;
    fn read_into(
        view: &mut views::Write<'_, '_, B>,
        dst: &mut Vec<u8>,
    ) -> Result<usize, stream::Capacity>;
    fn pop_front(view: &mut views::Write<'_, '_, B>) -> Option<B>;
}

unsafe impl Queue<Vec<u8>> for Vec<u8> {
    type Input<'body> = stream::Payload<'body, stream::Projection<Vec<u8>>>;

    fn try_prepare<'body>(
        payload: stream::Payload<'body, stream::Projection<Vec<u8>>>,
    ) -> Result<Self::Input<'body>, stream::Capacity> {
        Ok(payload)
    }

    fn append<'a>(
        view: &mut views::Write<'a, '_, Vec<u8>>,
        input: Self::Input<'_>,
        _: &mut linked::raw::Reserve<
            map::Node<Vec<u8>>,
            &'a linked::raw::Store<map::Node<Vec<u8>>>,
            map::Tag,
        >,
    ) where
        Vec<u8>: 'a,
    {
        match input {
            stream::Payload::Borrowed(bytes) => {
                view.entry.buffer.assembled.extend_from_slice(bytes)
            }
            stream::Payload::Owned(bytes) => {
                append(&mut view.entry.buffer.assembled, bytes.into_inner())
            }
        }
    }

    const SEGMENTED: bool = false;

    fn clear(view: &mut views::Write<'_, '_, Vec<u8>>) {
        view.entry.buffer.assembled.clear();
    }

    fn try_reserve(&mut self, bytes: usize) -> Result<(), stream::Capacity> {
        self.try_grow(bytes)
            .map_err(|error| stream::Capacity::Allocation {
                error,
                requested: bytes,
            })
    }

    fn push_back<'a>(
        view: &mut views::Write<'a, '_, Vec<u8>>,
        buffer: Vec<u8>,
        slot: linked::raw::Vacant<
            map::Node<Vec<u8>>,
            &'a linked::raw::Store<map::Node<Vec<u8>>>,
            map::Tag,
        >,
        reserve: &mut linked::raw::Reserve<
            map::Node<Vec<u8>>,
            &'a linked::raw::Store<map::Node<Vec<u8>>>,
            map::Tag,
        >,
    ) where
        Vec<u8>: 'a,
    {
        unsafe { linked::raw::Reserve::recycle(depot::raw::Proof::new((reserve, slot))) };
        append(&mut view.entry.buffer.assembled, buffer);
    }

    fn read_into(
        view: &mut views::Write<'_, '_, Vec<u8>>,
        dst: &mut Vec<u8>,
    ) -> Result<usize, stream::Capacity> {
        let ready = &mut view.entry.buffer.assembled;
        let count = ready.len();
        if dst.is_empty() {
            mem::swap(dst, ready);
        } else {
            dst.try_grow(count)
                .map_err(|error| stream::Capacity::Allocation {
                    error,
                    requested: count,
                })?;
            dst.append(ready);
        }
        Ok(count)
    }

    fn pop_front(view: &mut views::Write<'_, '_, Vec<u8>>) -> Option<Vec<u8>> {
        let ready = &mut view.entry.buffer.assembled;
        (!ready.is_empty()).then(|| mem::take(ready))
    }
}

// SAFETY: only Map lends these queue views; their filled topology cannot escape.
unsafe impl<'d, const ADAPTIVE: bool> Queue<stream::RecvBuffer<'d, ADAPTIVE>>
    for fifo::Fifo<map::Tag>
{
    type Input<'body> = stream::Projection<stream::RecvBuffer<'d, ADAPTIVE>>;

    fn try_prepare<'body>(
        payload: stream::Payload<'body, Self::Input<'body>>,
    ) -> Result<Self::Input<'body>, stream::Capacity> {
        payload.try_owned()
    }

    fn append<'a>(
        view: &mut views::Write<'a, '_, stream::RecvBuffer<'d, ADAPTIVE>>,
        input: Self::Input<'_>,
        reserve: &mut linked::raw::Reserve<
            map::Node<stream::RecvBuffer<'d, ADAPTIVE>>,
            &'a linked::raw::Store<map::Node<stream::RecvBuffer<'d, ADAPTIVE>>>,
            map::Tag,
        >,
    ) where
        stream::RecvBuffer<'d, ADAPTIVE>: 'a,
    {
        let bytes = input.into_inner();
        if bytes.as_ref().is_empty() {
            return;
        }
        let slot = unsafe {
            linked::raw::Reserve::claim(depot::raw::Proof::new(reserve), map::Node::ready(bytes))
        };
        unsafe {
            linked::raw::Live::push_back(depot::raw::Proof::new((
                slot,
                &mut view.entry.buffer.assembled,
            )))
        };
    }

    const SEGMENTED: bool = true;

    fn clear(view: &mut views::Write<'_, '_, stream::RecvBuffer<'d, ADAPTIVE>>) {
        let ready = &mut view.entry.buffer.assembled;
        let mut queue = unsafe { view.arena.queue(ready) };
        while queue.pop_front().is_some() {}
    }

    fn try_reserve(&mut self, _: usize) -> Result<(), stream::Capacity> {
        Ok(())
    }

    fn push_back<'a>(
        view: &mut views::Write<'a, '_, stream::RecvBuffer<'d, ADAPTIVE>>,
        bytes: stream::RecvBuffer<'d, ADAPTIVE>,
        slot: linked::raw::Vacant<
            map::Node<stream::RecvBuffer<'d, ADAPTIVE>>,
            &'a linked::raw::Store<map::Node<stream::RecvBuffer<'d, ADAPTIVE>>>,
            map::Tag,
        >,
        _: &mut linked::raw::Reserve<
            map::Node<stream::RecvBuffer<'d, ADAPTIVE>>,
            &'a linked::raw::Store<map::Node<stream::RecvBuffer<'d, ADAPTIVE>>>,
            map::Tag,
        >,
    ) where
        stream::RecvBuffer<'d, ADAPTIVE>: 'a,
    {
        if bytes.as_ref().is_empty() {
            return;
        }
        unsafe {
            linked::raw::Live::push_back(depot::raw::Proof::new((
                slot.insert(map::Node::ready(bytes)),
                &mut view.entry.buffer.assembled,
            )))
        };
    }

    fn read_into(
        view: &mut views::Write<'_, '_, stream::RecvBuffer<'d, ADAPTIVE>>,
        dst: &mut Vec<u8>,
    ) -> Result<usize, stream::Capacity> {
        if view.entry.buffer.assembled.is_empty() {
            return Ok(0);
        }
        let count = (view.entry.buffer.next - view.entry.state.delivered_to()) as usize;
        dst.try_grow(count)
            .map_err(|error| stream::Capacity::Allocation {
                error,
                requested: count,
            })?;
        while let Some(segment) = Self::pop_front(view) {
            dst.extend_from_slice(segment.as_ref());
        }
        Ok(count)
    }

    fn pop_front(
        view: &mut views::Write<'_, '_, stream::RecvBuffer<'d, ADAPTIVE>>,
    ) -> Option<stream::RecvBuffer<'d, ADAPTIVE>> {
        let ready = &mut view.entry.buffer.assembled;
        let node = unsafe { view.arena.queue(ready) }.pop_front()?;
        Some(node.bytes)
    }
}

fn append(ready: &mut Vec<u8>, mut buffer: Vec<u8>) {
    if ready.is_empty() {
        mem::swap(ready, &mut buffer);
    } else {
        ready.append(&mut buffer);
    }
}

const _: () = assert!(usize::BITS == u64::BITS);

type Reserve<'a, B> =
    linked::raw::Reserve<map::Node<B>, &'a linked::raw::Store<map::Node<B>>, map::Tag>;

pub(super) fn clear<B: stream::Recv>(view: &mut views::Write<'_, '_, B>) {
    // SAFETY: this head belongs to the view's arena, which outlives the entry loan.
    while unsafe { view.arena.pop_front(&mut view.entry.buffer.head) }.is_some() {}
    view.entry.buffer.ranges = 0;
    <B::Ready as Queue<B>>::clear(view);
}

pub(super) fn ranges<'a, B: stream::Recv>(
    view: &views::Read<'a, B>,
) -> impl Iterator<Item = ops::Range<u64>> + 'a {
    // SAFETY: the receive entry retains its original head and arena under this loan.
    unsafe { view.arena.iter(&view.buffer.head) }.map(|node| node.start..node.end())
}

fn apply<'a, B: stream::Recv + 'a>(
    view: &mut views::Write<'a, '_, B>,
    prepared: recv::Prepared<'_, B>,
    reserve: &mut Reserve<'a, B>,
) {
    match prepared.ranges {
        plan::Prepared::Empty => {}
        plan::Prepared::One(value) => piece(view, value, reserve),
        plan::Prepared::Many(pieces) => {
            for value in pieces {
                piece(view, value, reserve);
            }
        }
    }
    view.entry.state.record(prepared.end, frame::Boundary::More);
    if let Some(end) = prepared.final_size {
        view.entry.state.record(end, frame::Boundary::End);
    }
}

fn piece<'a, B: stream::Recv + 'a>(
    view: &mut views::Write<'a, '_, B>,
    piece: plan::Piece<'_, B>,
    reserve: &mut Reserve<'a, B>,
) {
    match piece {
        plan::Piece::Ready { part, bytes } => {
            let end = part.end();
            <B::Ready as Queue<B>>::append(view, bytes, reserve);
            view.entry.buffer.next = end;
            drain(view, reserve);
        }
        plan::Piece::Gap { part, bytes } => {
            let start = part.start();
            let buffer = &mut view.entry.buffer;
            let mut cursor = unsafe { view.arena.cursor(&mut buffer.head) };
            while cursor.current().is_some_and(|node| node.start < start) {
                cursor.advance();
            }
            unsafe {
                linked::raw::Cursor::insert(depot::raw::Proof::new((
                    &mut cursor,
                    linked::raw::Reserve::claim(
                        depot::raw::Proof::new(&mut *reserve),
                        map::Node::piece(part, bytes),
                    ),
                )))
            };
            buffer.ranges += 1;
        }
    }
}

fn drain<'a, B: stream::Recv + 'a>(
    view: &mut views::Write<'a, '_, B>,
    reserve: &mut Reserve<'a, B>,
) {
    while let Some(entry) = unsafe { view.arena.front_entry(&mut view.entry.buffer.head) } {
        let start = entry.get().start;
        if start > view.entry.buffer.next {
            break;
        }
        let end = entry.get().end();
        let (node, slot) = entry.take();
        if end > view.entry.buffer.next {
            let skip = (view.entry.buffer.next - start) as usize;
            let bytes = node.bytes.into_suffix(skip);
            <B::Ready as Queue<B>>::push_back(view, bytes, slot, reserve);
            view.entry.buffer.next = end;
        } else {
            unsafe { linked::raw::Reserve::recycle(depot::raw::Proof::new((&mut *reserve, slot))) };
        }
        view.entry.buffer.ranges -= 1;
    }
}

pub(super) fn publish<'a, 'id, B: stream::Recv + 'a>(
    bound: Bound<'id, '_, B>,
    slots: &mut slot::Table<map::Side, recv::Entry<B>, Option<readable::Handle>>,
    arena: &'a depot::raw::Arena<map::Node<B>, map::Tag>,
    reserve: &mut Reserve<'a, B>,
    table: &mut scopes::Committed<'_, 'id>,
    events: &mut queue::Permit<'_>,
) {
    let Bound {
        index,
        resident,
        data,
    } = bound;
    let resident = match resident {
        Entry::Occupied(lease) => lease,
        Entry::Vacant(fresh) => fresh.commit(),
    };
    // SAFETY: the batch retains its original slot table until all prepared rows publish.
    let node = unsafe { slot::raw::at_mut(slots, index) };
    let readable = data.readable;
    apply(
        &mut views::Write {
            entry: &mut node.value,
            arena,
        },
        data,
        reserve,
    );
    if readable {
        let key = resident.local().key();
        let hold = table.hold(&resident);
        if matches!(
            events.push_read(hold, key, &mut node.auxiliary, node.id),
            queue::Push::Rollback
        ) {
            table.refund(&resident);
        }
    }
}

// SAFETY: the original proof holds this exact receive pool, slot and live generation.
unsafe impl<'a, B: stream::Recv> depot::raw::Project<map::Handle> for &'a mut map::Map<B> {
    type Output = map::Occupied<'a, B>;

    unsafe fn project(self, handle: map::Handle) -> Self::Output {
        map::Occupied {
            entry: unsafe {
                depot::raw::Project::<_, ()>::project(&mut self.core, *handle.0.value())
            },
            arena: &self.ranges,
        }
    }
}

pub(in crate::conn::stream) fn release<
    'conn,
    'd,
    const CONNECTION: bool,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
>(
    credit: credit::Credit<'conn, CONNECTION>,
    access: &mut Access<'conn, 'd, DOMAIN, B, TRACKED>,
) {
    let credit = credit.credit;
    if let Some(bytes) = NonZero::new(credit.bytes) {
        let conn = &mut access.machine;
        let ctrl = &mut conn.protocol.control;
        let Streams { state, events } = &mut conn.streams;
        let local = state.local();
        let State {
            resident: table,
            receive: recv,
            ..
        } = state;
        let starts = recv.initial_stream_data;
        // SAFETY: Access and credit retain the same invariant connection brand.
        // This positive debt prevents the original occupied epoch's reclamation.
        let slot = unsafe { depot::raw::Project::project(&mut recv.map, credit.handle) };
        let id = slot.id();
        let base = starts.credit(streams::Relative::new(id, local));
        let free = bytes.get() as u64;
        let retired = slot.finish(base, free, ctrl, table, events);
        state.finish_recv::<CONNECTION>(free, retired, ctrl);
    }
}
