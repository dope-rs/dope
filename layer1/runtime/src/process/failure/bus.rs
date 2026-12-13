use std::{mem, num::NonZeroU32};

use dope_core::platform::affinity;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Event {
    Installed,
    Ready,
    Drain,
    Done,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Invalid(u8);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordSize {
    pub expected: usize,
    pub actual: usize,
}

#[derive(Debug)]
pub struct Startup<C = affinity::Cpu> {
    pub cpu: C,
    pub event: Event,
    pub workers: NonZeroU32,
    pub installed: u32,
    pub ready: u32,
    pub gated: bool,
}

#[derive(Debug)]
pub struct Drain<C = affinity::Cpu> {
    pub cause: DrainCause<C>,
    pub workers: NonZeroU32,
    pub drained: u32,
    pub done: u32,
}

#[derive(Debug)]
pub enum DrainCause<C = affinity::Cpu> {
    Event { cpu: C, event: Event },
    Order,
}

#[derive(Debug)]
pub struct Shutdown<C = affinity::Cpu> {
    pub cpu: C,
    pub event: Event,
    pub workers: NonZeroU32,
    pub done: u32,
}

impl Event {
    pub(in crate::process) const fn encode(self) -> u8 {
        self as u8
    }

    pub(in crate::process) const fn decode(value: u8) -> Result<Self, Invalid> {
        match value {
            0 => Ok(Self::Installed),
            1 => Ok(Self::Ready),
            2 => Ok(Self::Drain),
            3 => Ok(Self::Done),
            4 => Ok(Self::Failed),
            value => Err(Invalid(value)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Write {
    Syscall(dope_core::Errno),
    Record(RecordSize),
    Shutdown(dope_core::Errno),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fault {
    pub event: Event,
    pub failure: Write,
    pub shutdown: Option<dope_core::Errno>,
}

#[derive(Debug)]
pub enum Report {
    Clean,
    Failed(Fault),
}

#[derive(Debug)]
pub struct Sequence {
    pub gated: bool,
    pub previous: Option<Event>,
    pub event: Event,
}

#[derive(Debug)]
pub enum Read {
    Syscall(dope_core::Errno),
    /// The coordinator consumed this Main after an exact shutdown failure.
    Stopped(dope_core::Errno),
    Closed,
    Event(Invalid),
    Sequence(Sequence),
}

const _: () = {
    assert!(mem::size_of::<Event>() == mem::size_of::<u8>());
    assert!(mem::size_of::<Invalid>() == mem::size_of::<u8>());
};
