use crate::Length;
use dope_sys::{
    memory::{Receive, buffer::canary},
    probe::receive::{self, Receive as _},
    ring::cqe::flags::Buffer,
};
use o3::buffer::storage::provided::native;
use std::num::NonZero;

use crate::reactor::{
    buffers::{
        self,
        cleanup::{Create, Pending},
    },
    cq,
};

pub use payload::Payload;

mod payload;

#[derive(Debug)]
pub struct Canary {
    pub(in crate::reactor) producer: buffers::Producer,
    context: buffers::Context,
}

impl From<Canary> for Pending {
    fn from(canary: Canary) -> Self {
        Self {
            current: canary.producer.into_region(),
            context: Some(canary.context.into_region()),
        }
    }
}

type Failure =
    canary::Failure<Buffer, Length, NonZero<u32>, receive::Failure<cq::Capacity, cq::Length>>;

impl TryFrom<buffers::Context> for Canary {
    type Error = Create;
    fn try_from(context: buffers::Context) -> Result<Self, Create> {
        let producer = match buffers::Producer::try_new(&context) {
            Ok(producer) => producer,
            Err(state) => return Err(state.close(context)),
        };
        Ok(Self { producer, context })
    }
}
impl Canary {
    pub fn try_new(layout: Receive) -> Result<Self, Create> {
        Self::try_from(buffers::Context::try_new(layout)?)
    }

    pub fn select(&mut self, index: Buffer) -> Result<Selection<'_>, Buffer> {
        Ok(Selection {
            selected: self.context.0.select(index.0).ok_or(index)?,
            producer: &mut self.producer,
        })
    }

    pub fn inspect(
        &mut self,
        index: Buffer,
        len: Length,
        mode: receive::Mode,
        expected: &[u8],
    ) -> Result<(), Failure> {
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

pub struct Selection<'a> {
    selected: native::raw::Selected<'a, Receive>,
    producer: &'a mut buffers::Producer,
}

impl Selection<'_> {
    pub fn bytes(&self, len: Length) -> Result<&[u8], (Length, NonZero<u32>)> {
        self.selected
            .bytes(len.get())
            .ok_or_else(|| (len, self.producer.layout.width.nonzero()))
    }

    pub fn release(self) {
        self.producer.defer(Buffer(self.selected.into_index()));
        self.producer.flush();
    }
}
