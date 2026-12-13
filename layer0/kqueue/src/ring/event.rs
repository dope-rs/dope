use std::os::fd::{AsRawFd, OwnedFd};

use crate::reactor::{read, retry};
use dope_sys::{
    Errno,
    engine::{Local, Receipt},
    io::{
        reactor::complete::{self, Dequeued, flags::Flow},
        socket::accept,
    },
    ring::cqe::{
        Cqe,
        flags::{self, Flags},
        outcome::Outcome,
    },
    table::registry::Failure,
};
use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

use crate::{
    ring::sealed::slots::{Accepted, Slots},
    store::buffer::Buffer,
};

type Count = bounded::raw::U32<0, { MAX as u32 }>;

pub(crate) struct Event<T> {
    raw: Cqe<T>,
    local: Option<Local>,
}

pub(crate) fn registration(cause: Failure) -> Errno {
    match cause {
        Failure::Slot => Errno::BAD_DESCRIPTOR,
        Failure::TargetOccupied | Failure::FileOccupied => Errno::ALREADY_EXISTS,
        Failure::TargetFull => Errno::TOO_MANY_FILES,
    }
}

impl<T: complete::Token> Event<T> {
    fn packet(token: T, result: Result<i32, Errno>, flags: Flags) -> Self {
        let outcome = result.map_or_else(Outcome::from_error, Outcome::new);
        Self {
            raw: Cqe::new(token, outcome, flags),
            local: None,
        }
    }

    pub(crate) fn new(token: T, result: Result<i32, Errno>) -> Self {
        Self::packet(token, result, Flags::new(0))
    }

    pub(crate) fn opened(token: T, result: Result<OwnedFd, Errno>) -> Self {
        match result {
            Ok(file) => Self::new(token, Ok(file.as_raw_fd())).with(Local::File(file)),
            Err(error) => Self::new(token, Err(error)),
        }
    }

    pub(crate) fn bytes(token: T, result: Result<Count, Errno>) -> Self {
        Self::new(token, result.map(|len| len.get() as i32))
    }

    pub(crate) fn sync(token: T, result: Result<(), Errno>) -> Self {
        Self::new(token, result.map(|()| 0))
    }

    pub(crate) fn selected(key: usize, buffer: Buffer) -> Self {
        let flags = Flags::receive(Flow::More, Some(flags::Buffer(buffer.bid())));
        Self::packet(T::decode(key as u64), Ok(buffer.len().get() as i32), flags)
    }

    pub(crate) fn with(mut self, local: Local) -> Self {
        self.local = Some(local);
        self
    }

    pub(crate) fn terminal(self) -> Receipt<T, Local> {
        Receipt {
            raw: self.raw,
            local: Some(Dequeued::Emit(self.local.unwrap_or(Local::Terminal))),
        }
    }

    pub(crate) fn receipt(event: Dequeued<Self>) -> Receipt<T, Local> {
        match event {
            Dequeued::Emit(Self {
                raw,
                local: Some(Local::Terminal),
            }) => Receipt {
                raw,
                local: Some(Dequeued::Reclaim(Local::Terminal)),
            },
            Dequeued::Emit(Self { raw, local }) => Receipt {
                raw,
                local: local.map(Dequeued::Emit),
            },
            Dequeued::Reclaim(Self { raw, local }) => Receipt {
                raw,
                local: Some(Dequeued::Reclaim(match local {
                    Some(value) => value,
                    None => Local::Packet,
                })),
            },
        }
    }
}

impl<T: complete::Token> complete::Event for Event<T> {
    type Key = usize;

    fn token(&self) -> Option<usize> {
        Some(self.raw.into_parts().token.encode() as usize)
    }

    fn is_terminal(&self) -> bool {
        self.raw.into_parts().flags.meta().flow() == Flow::Last
    }
}

impl<T: complete::Token> read::Complete for Event<T> {
    type Accepted = Accepted;
    type Flow = Flow;

    const LAST: Flow = Flow::Last;
    const MORE: Flow = Flow::More;

    fn accepted(key: usize, accepted: Accepted, flow: Flow) -> Self {
        Self::packet(
            T::decode(key as u64),
            Ok(u32::from(accepted) as i32),
            Flags::receive(flow, None),
        )
    }

    fn rejected(key: usize, cause: accept::Error, flow: Flow) -> Self {
        let error = match &cause {
            accept::Error::Syscall(errno) | accept::Error::Capacity { close: Err(errno) } => *errno,
            accept::Error::Setup(setup) => setup.fault,
            accept::Error::Registration(cause) => registration(*cause),
            accept::Error::Capacity { close: Ok(()) } => Errno::TOO_MANY_FILES,
        };
        Self::control(key, Err(error), flow).with(Local::Accept(cause))
    }

    fn control(key: usize, result: Result<(), Errno>, flow: Flow) -> Self {
        Self::packet(
            T::decode(key as u64),
            result.map(|()| 0),
            Flags::receive(flow, None),
        )
    }
}

impl<T: complete::Token> retry::Complete<Slots> for Event<T> {
    fn sent(key: usize, result: Result<Count, Errno>) -> Self {
        Self::bytes(T::decode(key as u64), result)
    }

    fn connected(key: usize, result: Result<(), Errno>) -> Self {
        Self::sync(T::decode(key as u64), result)
    }
}
