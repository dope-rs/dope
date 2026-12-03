use std::num;

use dope_sys::{
    Cloexec, Errno, Nonblock,
    io::socket::{Origin, Setup, SetupOrigin, addr, option},
};

use crate::{
    driver::result,
    io::{
        socket,
        socket::install::{Operation, adopt, receive, slot},
    },
};

/// Exact bootstrap failure with typed validation and numeric OS causes.
#[derive(PartialEq, Eq, Debug)]
pub enum Error {
    Slot(slot::Error),
    Receive(receive::Error),
    Adopt(adopt::Error),
    Listening(<crate::Backend as option::Source>::Listening),
    FastOpen(num::NonZero<i32>),
    Address(socket::Error),
    LocalAddress(addr::Local<Errno>),
    DescriptorFlags(crate::Errno),
    CloseOnExec(crate::Errno),
    StatusFlags(crate::Errno),
    Nonblocking(crate::Errno),
    Sigpipe(crate::Errno),
    System {
        operation: Operation,
        fault: crate::Errno,
    },
    Kernel {
        operation: Operation,
        cause: result::Kernel,
    },
}

impl Error {
    pub(crate) fn create(error: Origin) -> Self {
        match error {
            Origin::Socket(errno) => Self::syscall(Operation::Socket, errno),
            Origin::Setup(error) => Self::setup(error),
        }
    }

    pub(crate) const fn validate(fault: dope_sys::Errno) -> Self {
        Self::syscall(Operation::Validate, fault)
    }

    pub(crate) fn reuse((reuse, errno): (socket::Reuse, dope_sys::Errno)) -> Self {
        let op = match reuse {
            socket::Reuse::Address => Operation::ReuseAddress,
            socket::Reuse::Port => Operation::ReusePort,
        };
        Self::syscall(op, errno)
    }

    pub(crate) fn setup(error: Setup) -> Self {
        match error.origin() {
            SetupOrigin::Cloexec(Cloexec::Get(error)) => Self::DescriptorFlags(error),
            SetupOrigin::Cloexec(Cloexec::Set(error)) => Self::CloseOnExec(error),
            SetupOrigin::Nonblock(Nonblock::Get(error)) => Self::StatusFlags(error),
            SetupOrigin::Nonblock(Nonblock::Set(error)) => Self::Nonblocking(error),
            SetupOrigin::Sigpipe(error) => Self::Sigpipe(error),
        }
    }

    pub(crate) const fn syscall(op: Operation, fault: dope_sys::Errno) -> Self {
        Self::System {
            operation: op,
            fault,
        }
    }

    pub(crate) const fn kernel(op: Operation, cause: result::Kernel) -> Self {
        Self::Kernel {
            operation: op,
            cause,
        }
    }
}
