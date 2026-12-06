use std::os::fd::BorrowedFd;

use dope_sys::io::socket::route::{
    Attach, Plan,
    count::Index,
    install::{Error, Operation},
};

use crate::sockets;

mod program;
mod source;

pub struct Installer<'a> {
    plan: Plan,
    filter: &'a mut [libc::sock_filter],
}

impl Attach for Installer<'_> {
    fn try_attach(&self, socket: BorrowedFd<'_>) -> Result<(), Error> {
        let mut code = [program::EMPTY; program::MAX];
        sockets::ffi::attach(
            socket,
            program::build(&mut code, self.plan, None),
            Operation::Program,
        )
    }

    fn try_filter(&mut self, key: Index, socket: BorrowedFd<'_>) -> Result<(), Error> {
        let index = self.filter.len() - 3;
        self.filter[index].k = key.into_raw() as u32;
        sockets::ffi::attach(socket, self.filter, Operation::Filter)
    }
}
