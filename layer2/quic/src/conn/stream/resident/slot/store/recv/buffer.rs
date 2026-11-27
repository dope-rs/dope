use crate::conn::stream::resident::slot::store::recv::map;
use crate::{stream, wire::ranges::plan};
use o3::depot::{arena::linked::head, capacity};

pub(in crate::conn::stream::resident::slot::store::recv) struct Buffer<B: stream::Recv = Vec<u8>> {
    pub(in crate::conn::stream::resident::slot::store::recv) assembled: B::Ready,
    pub(in crate::conn::stream::resident::slot::store::recv) head: head::List<map::Tag>,
    pub(in crate::conn::stream::resident::slot::store::recv) next: u64,
    pub(in crate::conn::stream::resident::slot::store::recv) ranges: usize,
}

pub(in crate::conn) struct Prepared<'body, B: stream::Recv> {
    pub(in crate::conn::stream::resident::slot::store::recv) ranges: plan::Prepared<'body, B>,
    pub(in crate::conn::stream::resident::slot::store::recv) end: u64,
    pub(in crate::conn::stream::resident::slot::store::recv) final_size: Option<u64>,
    pub(in crate::conn::stream::resident::slot::store::recv) slots: capacity::Count,
    pub(in crate::conn::stream::resident::slot::store::recv) readable: bool,
}

impl<B: stream::Recv> Default for Buffer<B> {
    fn default() -> Self {
        Self {
            assembled: B::Ready::default(),
            head: head::List::new(),
            next: 0,
            ranges: 0,
        }
    }
}

const _: () = assert!(usize::BITS <= u64::BITS);

impl<B: stream::Recv> Prepared<'_, B> {
    pub(in crate::conn) fn slots(&self) -> capacity::Count {
        self.slots
    }
}

const _: () = assert!(
    size_of::<Prepared<'_, Vec<u8>>>()
        == size_of::<plan::Prepared<'_, Vec<u8>>>() + 4 * size_of::<usize>()
);
