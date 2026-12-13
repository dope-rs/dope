use crate::conn::stream::resident::slot::store::recv::map::{self, sealed::Assembly, views};
use crate::stream::{self, RecvBuffer};
use o3::{
    alloc::Global,
    buffer::bytes::Source,
    depot::{arena::linked::fifo, queue::indexed::keyed},
};
use std::mem;

pub trait Queue<B: stream::Recv<Ready = Self>>: Default + Assembly<B> {
    type Input<'body>: AsRef<[u8]>;
    type Lane: keyed::Lane;
    const SEGMENTED: bool;
    fn try_prepare<'body>(
        payload: Source<'body, stream::Projection<B>>,
    ) -> Result<Self::Input<'body>, stream::Capacity>;
    fn append(
        &mut self,
        bytes: Self::Input<'_>,
        edit: &mut keyed::Edit<'_, '_, map::Node<B>, Self::Lane>,
    );
    fn contiguous(&mut self) -> Option<&mut Vec<u8>>;
    fn try_reserve(&mut self, bytes: usize) -> Result<(), stream::Capacity>;
    fn push_back(&mut self, bytes: B, slot: keyed::Taken<'_, '_, map::Node<B>, Self::Lane>);
    fn read_into(
        view: &mut views::Write<'_, B>,
        dst: &mut Vec<u8>,
    ) -> Result<usize, stream::Capacity>;
    fn pop_front(view: &mut views::Write<'_, B>) -> Option<B>;
}

impl Queue<Vec<u8>> for Vec<u8> {
    type Input<'body> = Source<'body, stream::Projection<Vec<u8>>>;
    type Lane = ();
    const SEGMENTED: bool = false;

    fn try_prepare<'body>(
        payload: Source<'body, stream::Projection<Vec<u8>>>,
    ) -> Result<Self::Input<'body>, stream::Capacity> {
        Ok(payload)
    }

    fn append(
        &mut self,
        bytes: Self::Input<'_>,
        _: &mut keyed::Edit<'_, '_, map::Node<Vec<u8>>, Self::Lane>,
    ) {
        match bytes {
            Source::Borrowed(bytes) => self.extend_from_slice(bytes),
            Source::Owned(bytes) => append(self, bytes.into_inner()),
        }
    }

    fn contiguous(&mut self) -> Option<&mut Vec<u8>> {
        Some(self)
    }

    fn try_reserve(&mut self, bytes: usize) -> Result<(), stream::Capacity> {
        Global
            .try_grow(self, bytes)
            .map_err(|error| stream::Capacity::Allocation {
                error,
                requested: bytes,
            })
    }

    fn push_back(
        &mut self,
        bytes: Vec<u8>,
        slot: keyed::Taken<'_, '_, map::Node<Vec<u8>>, Self::Lane>,
    ) {
        slot.recycle();
        append(self, bytes);
    }

    fn read_into(
        view: &mut views::Write<'_, Vec<u8>>,
        dst: &mut Vec<u8>,
    ) -> Result<usize, stream::Capacity> {
        let ready = &mut view.entry().buffer.assembled;
        let count = ready.len();
        if dst.is_empty() {
            mem::swap(dst, ready);
        } else {
            Queue::try_reserve(dst, count)?;
            dst.append(ready);
        }
        Ok(count)
    }

    fn pop_front(view: &mut views::Write<'_, Vec<u8>>) -> Option<Vec<u8>> {
        let ready = &mut view.entry().buffer.assembled;
        (!ready.is_empty()).then(|| mem::take(ready))
    }
}

impl<'d, const ADAPTIVE: bool> Queue<RecvBuffer<'d, ADAPTIVE>> for () {
    type Input<'body> = RecvBuffer<'d, ADAPTIVE>;
    type Lane = fifo::Fifo;
    const SEGMENTED: bool = true;

    fn try_prepare<'body>(
        payload: Source<'body, stream::Projection<RecvBuffer<'d, ADAPTIVE>>>,
    ) -> Result<Self::Input<'body>, stream::Capacity> {
        stream::Projection::try_owned(payload).map(stream::Projection::into_inner)
    }

    fn append(
        &mut self,
        bytes: Self::Input<'_>,
        edit: &mut keyed::Edit<'_, '_, map::Node<RecvBuffer<'d, ADAPTIVE>>, Self::Lane>,
    ) {
        if edit.try_push(map::Node::ready(bytes)).is_err() {
            unreachable!("parts")
        }
    }

    fn contiguous(&mut self) -> Option<&mut Vec<u8>> {
        None
    }

    fn try_reserve(&mut self, _: usize) -> Result<(), stream::Capacity> {
        Ok(())
    }

    fn push_back(
        &mut self,
        bytes: RecvBuffer<'d, ADAPTIVE>,
        slot: keyed::Taken<'_, '_, map::Node<RecvBuffer<'d, ADAPTIVE>>, Self::Lane>,
    ) {
        slot.push_back(map::Node::ready(bytes));
    }

    fn read_into(
        view: &mut views::Write<'_, RecvBuffer<'d, ADAPTIVE>>,
        dst: &mut Vec<u8>,
    ) -> Result<usize, stream::Capacity> {
        if view.row.ready_count() == 0 {
            return Ok(0);
        }
        let entry = view.entry();
        let count = (entry.buffer.next - entry.state.delivered_to()) as usize;
        Queue::try_reserve(dst, count)?;
        while let Some(segment) = Self::pop_front(view) {
            dst.extend_from_slice(segment.as_ref());
        }
        Ok(count)
    }

    fn pop_front(
        view: &mut views::Write<'_, RecvBuffer<'d, ADAPTIVE>>,
    ) -> Option<RecvBuffer<'d, ADAPTIVE>> {
        Some(view.row.pop_front()?.bytes)
    }
}

fn append(ready: &mut Vec<u8>, mut buffer: Vec<u8>) {
    if ready.is_empty() {
        mem::swap(ready, &mut buffer);
    } else {
        ready.append(&mut buffer);
    }
}
