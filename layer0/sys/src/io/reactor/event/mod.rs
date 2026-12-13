use std::{convert::Infallible, num::NonZero};

use crate::{Errno, io::reactor::complete::flags::Flow, table::closed};

pub mod fault;
pub mod kind;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Connect {
    Option(Errno),
    Connect(Errno),
}

pub trait Report {
    type Event;
    fn report(&mut self, event: Self::Event);
}

#[derive(Debug)]
pub enum Reclaimed<F, P, C, T, S, A, E, L, M, R, X> {
    Fault(F),
    Reactor(P),
    Cancellation(C),
    Close {
        slot: S,
        file: closed::File<M>,
        reactor: Result<(), P>,
    },
    Accept {
        echo: E,
        result: Result<R, A>,
        flow: Flow,
    },
    Poll {
        echo: E,
        result: Result<NonZero<u32>, Errno>,
    },
    AcceptRoute {
        target: T,
        cause: A,
        flow: Flow,
    },
    Recv {
        echo: E,
        result: Result<usize, Errno>,
        flow: Flow,
    },
    RecvRoute {
        target: T,
        result: Result<L, Errno>,
        flow: Flow,
    },
    Send {
        echo: E,
        result: Result<L, Errno>,
    },
    Connect {
        echo: E,
        result: Result<(), Connect>,
    },
    Socket {
        echo: E,
        slot: S,
        result: Result<(), X>,
        close: Option<Result<(), Errno>>,
    },
    Open {
        echo: E,
        result: Result<(), Errno>,
        close: Option<Result<(), Errno>>,
        flow: Flow,
    },
    Write {
        echo: E,
        result: Result<L, Errno>,
    },
    Read {
        echo: E,
        result: Result<L, Errno>,
    },
    Sync {
        echo: E,
        result: Result<(), Errno>,
    },
    Tuning {
        echo: E,
        result: Result<(), Errno>,
    },
    Shutdown,
    CloseRoute {
        target: T,
        cause: Errno,
    },
}

impl<F, P, C: Copy, T, S, A, E, L, M, R, X> From<&C>
    for Reclaimed<F, P, C, T, S, A, E, L, M, R, X>
{
    fn from(failure: &C) -> Self {
        Self::Cancellation(*failure)
    }
}

impl<F, P, C, T, S, A, E, L, M, R, X, S0, M0, P0> From<closed::Completed<S0, M0, P0>>
    for Reclaimed<F, P, C, T, S, A, E, L, M, R, X>
where
    S: From<S0>,
    M: From<M0>,
    P: From<P0>,
{
    fn from(done: closed::Completed<S0, M0, P0>) -> Self {
        Self::Close {
            slot: done.slot.into(),
            file: match done.file {
                closed::File::Missing(cause) => closed::File::Missing(cause.into()),
                closed::File::Closed(result) => closed::File::Closed(result),
            },
            reactor: match done.reactor {
                Ok(()) => Ok(()),
                Err(cause) => Err(cause.into()),
            },
        }
    }
}

impl<F, P, C, T, S, A, E, L, M, R, X> From<Infallible>
    for Reclaimed<F, P, C, T, S, A, E, L, M, R, X>
{
    fn from(value: Infallible) -> Self {
        match value {}
    }
}
