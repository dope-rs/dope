use crate::core::driver::result;
use crate::manifold::network::listener::conn::Transmit;
use dope::manifold::network::conn::event;
use std::mem;
/// Number of bytes retained across receive chunks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Buffer(u64);

impl Buffer {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Number of receive chunks retained for one connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Chunks(usize);

impl Chunks {
    pub const fn new(value: usize) -> Self {
        Self(value)
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Local {
    BufferedBytesTooLarge { actual: Buffer, maximum: Buffer },
    ChunkCountTooLarge { actual: Chunks, maximum: Chunks },
    RetentionExhausted,
    Submission(result::SubmitError),
    Receive(event::ParkError),
}

impl From<event::ParkError> for Local {
    fn from(cause: event::ParkError) -> Self {
        match cause {
            event::ParkError::Submit(error) => Self::Submission(error),
            cause => Self::Receive(cause),
        }
    }
}

#[derive(Debug)]
pub enum Edge<E> {
    Wire(E),
    Transport(crate::core::Errno),
    Transmit(Transmit),
}

#[derive(Debug)]
pub enum Read<E> {
    Local(Local),
    Edge(Edge<E>),
    LocalThenEdge { local: Local, edge: Edge<E> },
}

impl<E> Edge<E> {
    fn map_ref<'a, F>(&'a self, map: impl FnOnce(&'a E) -> F) -> Edge<F> {
        match self {
            Self::Wire(cause) => Edge::Wire(map(cause)),
            Self::Transport(cause) => Edge::Transport(*cause),
            Self::Transmit(cause) => Edge::Transmit(*cause),
        }
    }
}

impl<E> Read<E> {
    pub fn map_ref<'a, F>(&'a self, map: impl FnOnce(&'a E) -> F) -> Read<F> {
        match self {
            Self::Local(local) => Read::Local(*local),
            Self::Edge(edge) => Read::Edge(edge.map_ref(map)),
            Self::LocalThenEdge { local, edge } => Read::LocalThenEdge {
                local: *local,
                edge: edge.map_ref(map),
            },
        }
    }
}

const _: () = assert!(mem::size_of::<Buffer>() == mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Chunks>() == mem::size_of::<usize>());
