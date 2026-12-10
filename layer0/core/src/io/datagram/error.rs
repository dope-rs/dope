use std::net;

use dope_sys::io::socket::{Create, addr, route, route::install};
use o3::alloc;

use crate::{Errno, io::datagram};

/// Exact routed-group construction failure.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Allocation(alloc::Error),
    Unsupported {
        address: net::SocketAddr,
        plan: route::Plan,
    },
    Address(addr::Error),
    LocalAddress(addr::Local<dope_sys::Errno>),
    Create(Create),
    Syscall {
        operation: datagram::Operation,
        errno: Errno,
    },
}

impl Error {
    pub(crate) const fn syscall(op: datagram::Operation, errno: Errno) -> Self {
        Self::Syscall {
            operation: op,
            errno,
        }
    }

    pub(crate) fn install(error: install::Error) -> Self {
        let op = match error.operation {
            install::Operation::Program => datagram::Operation::ProgramAttach,
            install::Operation::Filter => datagram::Operation::FilterAttach,
        };
        Self::syscall(op, error.errno)
    }
}
