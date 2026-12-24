use crate::{
    kernel,
    socket::{self, addr},
};
use std::{
    os::fd::{self, AsRawFd as _},
    task,
};

/// receives bytes and the sender's address
pub enum Recv {}

impl Recv {
    pub fn recv<'a, const FLAGS: libc::c_int>(
        file: fd::BorrowedFd<'_>,
        output: &mut &'a mut [u8],
        mut address: Option<&mut addr::Storage>,
    ) -> Result<&'a mut [u8], kernel::Error> {
        const {
            use libc::MSG_DONTWAIT;
            assert!(FLAGS & !MSG_DONTWAIT == 0)
        };
        let fd = file.as_raw_fd();
        loop {
            use crate::kernel::sealed::extent;
            let bytes = output.as_mut_ptr().cast();
            // SAFETY: an exclusive buffer with its length, and exclusive address storage
            let raw = unsafe {
                match address.as_deref_mut() {
                    Some(address) => {
                        use libc::recvfrom;
                        let (address, len) = address.prepare();
                        recvfrom(fd, bytes, output.len(), FLAGS, address, len)
                    }
                    None => {
                        use libc::recv;
                        recv(fd, bytes, output.len(), FLAGS)
                    }
                }
            };
            if let task::Poll::Ready(done) = kernel::pending(extent(raw, output)) {
                return done;
            }
        }
    }
}

/// sends bytes to a peer
pub enum Send {}

impl Send {
    pub fn send<'a, const FLAGS: libc::c_int>(
        file: fd::BorrowedFd<'_>,
        input: &mut &'a [u8],
        address: Option<socket::Addr<'_>>,
    ) -> Result<&'a [u8], kernel::Error> {
        const {
            use crate::socket::NOW;
            assert!(FLAGS & !NOW == 0)
        };
        let fd = file.as_raw_fd();
        loop {
            use crate::kernel::sealed::written;
            let bytes = input.as_ptr().cast();
            // SAFETY: borrowed bytes and an optional address, both live through the call
            let raw = unsafe {
                match address.map(socket::Addr::parts) {
                    Some((target, len)) => {
                        use libc::sendto;
                        sendto(fd, bytes, input.len(), FLAGS, target.cast(), len)
                    }
                    None => {
                        use libc::send;
                        send(fd, bytes, input.len(), FLAGS)
                    }
                }
            };
            if let task::Poll::Ready(done) = kernel::pending(written(raw, input)) {
                return done;
            }
        }
    }
}
