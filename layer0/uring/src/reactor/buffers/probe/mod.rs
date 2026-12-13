use dope_sys::{
    memory::buffer::{
        self, canary,
        provided::{Context as _, Open as _, Producer as _},
    },
    probe::receive::{self, Receive as _},
    ring::cqe::flags::Buffer,
};
use o3::{
    base::num::bounded,
    buffer::{bytes::bounded::MAX, storage::provided::native},
};

use crate::reactor::{
    buffers::{
        self,
        cleanup::{Cleanup, Create, Pending},
    },
    cq,
};

pub use payload::Payload;

mod payload;

#[derive(Debug)]
pub struct Canary<L: buffer::Canary> {
    pub(in crate::reactor) producer: buffers::Producer<L>,
    context: buffers::Context<L>,
}

impl<L: buffer::Canary> From<Canary<L>> for Pending {
    fn from(canary: Canary<L>) -> Self {
        Self {
            current: canary.producer.into_region(),
            context: Some(canary.context.into_region()),
        }
    }
}

type Extent<L> = <L as buffer::Receive>::Extent;
type Length<L> = <Extent<L> as buffer::Extent>::Length;
type Capacity<L> = <Extent<L> as buffer::Extent>::Capacity;
type Failure<L> =
    canary::Failure<Buffer, Length<L>, Capacity<L>, receive::Failure<cq::Capacity, cq::Length>>;

impl<L: buffer::Canary> canary::Storage for Canary<L> {
    type Layout = L;
    type State = Cleanup;
    type Error = Create;

    fn new() -> Result<Self, Create> {
        Self::try_with(L::LAYOUT)
    }
}

impl<L: buffer::Canary> Canary<L> {
    pub fn try_with(layout: L) -> Result<Self, Create> {
        let context = buffers::Context::new(layout)?;
        let producer = match buffers::Producer::new(&context) {
            Ok(producer) => producer,
            Err(state) => return Err(state.close(context)),
        };
        Ok(Self { producer, context })
    }

    pub fn select(&mut self, index: Buffer) -> Result<Selection<'_, L>, Buffer> {
        Ok(Selection {
            selected: self.context.0.select(index.0).ok_or(index)?,
            producer: &mut self.producer,
        })
    }

    pub fn inspect(
        &mut self,
        index: Buffer,
        len: Length<L>,
        mode: receive::Mode,
        expected: &[u8],
    ) -> Result<(), Failure<L>> {
        let selected = self.select(index).map_err(canary::Failure::Index)?;
        let result = match selected.bytes(len) {
            Err((actual, capacity)) => Err(canary::Failure::Length { actual, capacity }),
            Ok(bytes) => match mode {
                receive::Mode::Data => {
                    Payload::bytes(bytes, expected).map_err(receive::Failure::Payload)
                }
                receive::Mode::Message => Payload::message(bytes, expected),
            }
            .map_err(canary::Failure::Inspect),
        };
        selected.release();
        result
    }
}

pub struct Selection<'a, L: buffer::Canary> {
    selected: native::raw::Selected<'a, L>,
    producer: &'a mut buffers::Producer<L>,
}

impl<L: buffer::Canary> Selection<'_, L> {
    pub fn bytes(&self, len: Length<L>) -> Result<&[u8], (Length<L>, Capacity<L>)> {
        let count: bounded::raw::U32<0, { MAX as u32 }> = len.into();
        self.selected
            .bytes(count.get())
            .ok_or_else(|| (len, self.producer.layout().limit()))
    }

    pub fn release(self) {
        self.producer.defer(Buffer(self.selected.into_index()));
        self.producer.flush();
    }
}
