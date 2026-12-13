use crate::{
    stream,
    wire::{frame, ranges::plan},
};

pub(in crate::conn::stream::resident::slot::store::recv) struct Buffer<B: stream::Recv = Vec<u8>> {
    pub(in crate::conn::stream::resident::slot::store::recv) assembled: B::Ready,
    pub(in crate::conn::stream::resident::slot::store::recv) next: u64,
}

pub(in crate::conn) struct Prepared<'body, B: stream::Recv> {
    pub(in crate::conn::stream::resident::slot::store::recv) ranges: plan::Prepared<'body, B>,
    pub(in crate::conn::stream::resident::slot::store::recv) end: u64,
    pub(in crate::conn::stream::resident::slot::store::recv) notice: Option<frame::Boundary>,
}

impl<B: stream::Recv> Default for Buffer<B> {
    fn default() -> Self {
        Self {
            assembled: B::Ready::default(),
            next: 0,
        }
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);

const _: () = assert!(
    size_of::<Prepared<'_, Vec<u8>>>()
        == size_of::<plan::Prepared<'_, Vec<u8>>>() + 2 * size_of::<usize>()
);
