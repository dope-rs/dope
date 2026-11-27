use crate::{
    conn::{
        stream::resident::slot::store::recv::map::{self, views},
        wire::ingress::frames,
    },
    stream,
};
use o3::alloc::VecExt as _;
use o3::depot::arena::linked::slots;
use o3::depot::{self};
use std::mem;

use crate::conn::stream::resident::slot::store::recv::map::ready::Segments;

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
        permit: &frames::CommitPermit<'_>,
        input: Self::Input<'_>,
        reserve: &mut slots::Reserve<map::Node<B>, &'a slots::Store<map::Node<B>>, map::Tag>,
    ) where
        B: 'a;
    fn clear(view: &mut views::Write<'_, '_, B>);
    fn try_reserve(&mut self, bytes: usize) -> Result<(), stream::Capacity>;
    fn push_back<'a>(
        view: &mut views::Write<'a, '_, B>,
        permit: &frames::CommitPermit<'_>,
        buffer: B,
        slot: slots::Vacant<map::Node<B>, &'a slots::Store<map::Node<B>>, map::Tag>,
        reserve: &mut slots::Reserve<map::Node<B>, &'a slots::Store<map::Node<B>>, map::Tag>,
    ) where
        B: 'a;
    fn read_into(
        view: &mut views::Write<'_, '_, B>,
        dst: &mut Vec<u8>,
    ) -> Result<usize, stream::Capacity>;
    fn read_owned(view: &mut views::Write<'_, '_, B>) -> Result<Option<Vec<u8>>, stream::Capacity>;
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
        _: &frames::CommitPermit<'_>,
        input: Self::Input<'_>,
        _: &mut slots::Reserve<map::Node<Vec<u8>>, &'a slots::Store<map::Node<Vec<u8>>>, map::Tag>,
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
        _: &frames::CommitPermit<'_>,
        buffer: Vec<u8>,
        slot: slots::Vacant<map::Node<Vec<u8>>, &'a slots::Store<map::Node<Vec<u8>>>, map::Tag>,
        reserve: &mut slots::Reserve<
            map::Node<Vec<u8>>,
            &'a slots::Store<map::Node<Vec<u8>>>,
            map::Tag,
        >,
    ) where
        Vec<u8>: 'a,
    {
        unsafe { slots::Reserve::recycle(depot::raw::Proof::new((reserve, slot))) };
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

    fn read_owned(
        view: &mut views::Write<'_, '_, Vec<u8>>,
    ) -> Result<Option<Vec<u8>>, stream::Capacity> {
        Ok(Self::pop_front(view))
    }

    fn pop_front(view: &mut views::Write<'_, '_, Vec<u8>>) -> Option<Vec<u8>> {
        let ready = &mut view.entry.buffer.assembled;
        (!ready.is_empty()).then(|| mem::take(ready))
    }
}

// SAFETY: only Map lends these queue views; their filled topology cannot escape.
unsafe impl<'d, const ADAPTIVE: bool> Queue<stream::RecvBuffer<'d, ADAPTIVE>> for Segments {
    type Input<'body> = stream::Projection<stream::RecvBuffer<'d, ADAPTIVE>>;

    fn try_prepare<'body>(
        payload: stream::Payload<'body, Self::Input<'body>>,
    ) -> Result<Self::Input<'body>, stream::Capacity> {
        payload.try_owned()
    }

    fn append<'a>(
        view: &mut views::Write<'a, '_, stream::RecvBuffer<'d, ADAPTIVE>>,
        _: &frames::CommitPermit<'_>,
        input: Self::Input<'_>,
        reserve: &mut slots::Reserve<
            map::Node<stream::RecvBuffer<'d, ADAPTIVE>>,
            &'a slots::Store<map::Node<stream::RecvBuffer<'d, ADAPTIVE>>>,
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
            slots::Reserve::claim(depot::raw::Proof::new(reserve), map::Node::ready(bytes))
        };
        unsafe {
            slots::Live::push_back(depot::raw::Proof::new((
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
        _: &frames::CommitPermit<'_>,
        bytes: stream::RecvBuffer<'d, ADAPTIVE>,
        slot: slots::Vacant<
            map::Node<stream::RecvBuffer<'d, ADAPTIVE>>,
            &'a slots::Store<map::Node<stream::RecvBuffer<'d, ADAPTIVE>>>,
            map::Tag,
        >,
        _: &mut slots::Reserve<
            map::Node<stream::RecvBuffer<'d, ADAPTIVE>>,
            &'a slots::Store<map::Node<stream::RecvBuffer<'d, ADAPTIVE>>>,
            map::Tag,
        >,
    ) where
        stream::RecvBuffer<'d, ADAPTIVE>: 'a,
    {
        if bytes.as_ref().is_empty() {
            return;
        }
        unsafe {
            slots::Live::push_back(depot::raw::Proof::new((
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

    fn read_owned(
        view: &mut views::Write<'_, '_, stream::RecvBuffer<'d, ADAPTIVE>>,
    ) -> Result<Option<Vec<u8>>, stream::Capacity> {
        let ready = &mut view.entry.buffer.assembled;
        let single = ready.len() == 1;
        let queue = unsafe { view.arena.queue(ready) };
        let Some(mut first) = queue.front_entry() else {
            return Ok(None);
        };
        if single {
            let bytes = first.get_mut().bytes.try_take()?;
            first.discard();
            return Ok(Some(bytes));
        }
        let count = (view.entry.buffer.next - view.entry.state.delivered_to()) as usize;
        let mut bytes = Vec::try_new(count).map_err(|error| stream::Capacity::Allocation {
            error,
            requested: count,
        })?;
        bytes.extend_from_slice(first.get_mut().bytes.as_ref());
        first.discard();
        while let Some(segment) = Self::pop_front(view) {
            bytes.extend_from_slice(segment.as_ref());
        }
        Ok(Some(bytes))
    }

    fn pop_front(
        view: &mut views::Write<'_, '_, stream::RecvBuffer<'d, ADAPTIVE>>,
    ) -> Option<stream::RecvBuffer<'d, ADAPTIVE>> {
        let ready = &mut view.entry.buffer.assembled;
        let node = unsafe { view.arena.queue(ready) }.pop_front()?;
        Some(node.into_bytes())
    }
}

fn append(ready: &mut Vec<u8>, mut buffer: Vec<u8>) {
    if ready.is_empty() {
        mem::swap(ready, &mut buffer);
    } else {
        ready.append(&mut buffer);
    }
}
