use dope_sys::{
    Errno, kernel, memory, probe,
    probe::{accept, receive, session},
    ring::{cqe::flags::Buffer, create},
};

use crate::{
    Admission, Setup, Unsupported, Update, error,
    reactor::cq::{Capacity, Length},
};

type Inspected<P, O, N, C> = session::Checked<
    P,
    O,
    kernel::Errno<error::Enter>,
    Buffer,
    N,
    C,
    receive::Failure<Capacity, Length>,
>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Primary<P, O, N, C> {
    Create(crate::Primary),
    Admission(Admission),
    Unsupported(Unsupported),
    Session(Setup),
    Probe(probe::Cause<P, O, kernel::Errno<error::Enter>>),
    Receive(Inspected<P, O, N, C>),
    Socket(probe::Syscall<P, probe::Creation>),
    Syscall(probe::Syscall<P, Errno>),
    Update(probe::Syscall<P, Update>),
    Accept(accept::Check<P>),
    Install(receive::Install<Update>),
    Send(P, receive::Send),
}

impl<P, O, N, C> From<crate::Primary> for Primary<P, O, N, C> {
    fn from(cause: crate::Primary) -> Self {
        Self::Create(cause)
    }
}

impl<P, O, N, C> From<Admission> for Primary<P, O, N, C> {
    fn from(cause: Admission) -> Self {
        Self::Admission(cause)
    }
}

impl<P, O, N, C> From<Unsupported> for Primary<P, O, N, C> {
    fn from(cause: Unsupported) -> Self {
        Self::Unsupported(cause)
    }
}

impl<P, O, N, C> From<Setup> for Primary<P, O, N, C> {
    fn from(cause: Setup) -> Self {
        Self::Session(cause)
    }
}

impl<P, O, N, C> From<probe::Cause<P, O, kernel::Errno<error::Enter>>> for Primary<P, O, N, C> {
    fn from(cause: probe::Cause<P, O, kernel::Errno<error::Enter>>) -> Self {
        Self::Probe(cause)
    }
}

impl<P, O, N, C> From<Inspected<P, O, N, C>> for Primary<P, O, N, C> {
    fn from(cause: Inspected<P, O, N, C>) -> Self {
        Self::Receive(cause)
    }
}

impl<P, O, N, C> From<probe::Syscall<P, probe::Creation>> for Primary<P, O, N, C> {
    fn from(cause: probe::Syscall<P, probe::Creation>) -> Self {
        Self::Socket(cause)
    }
}

impl<P, O, N, C> From<probe::Syscall<P, Errno>> for Primary<P, O, N, C> {
    fn from(cause: probe::Syscall<P, Errno>) -> Self {
        Self::Syscall(cause)
    }
}

impl<P, O, N, C> From<probe::Syscall<P, Update>> for Primary<P, O, N, C> {
    fn from(cause: probe::Syscall<P, Update>) -> Self {
        Self::Update(cause)
    }
}

impl<P, O, N, C> From<accept::Check<P>> for Primary<P, O, N, C> {
    fn from(cause: accept::Check<P>) -> Self {
        Self::Accept(cause)
    }
}

impl<P, O, N, C> From<receive::Install<Update>> for Primary<P, O, N, C> {
    fn from(cause: receive::Install<Update>) -> Self {
        Self::Install(cause)
    }
}

impl<P, O, N, C> From<memory::Error> for Primary<P, O, N, C> {
    fn from(cause: memory::Error) -> Self {
        Self::Create(create::Primary::Memory(cause))
    }
}

impl<P, O, N, C> From<(P, receive::Send)> for Primary<P, O, N, C> {
    fn from((probe, cause): (P, receive::Send)) -> Self {
        Self::Send(probe, cause)
    }
}
