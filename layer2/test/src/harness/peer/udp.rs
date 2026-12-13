use std::{net, num::NonZero, ops, os::fd};

use dope_core::{
    Backend, Errno,
    dope_sys::io::socket::{self, Socket as _, addr},
};
use dope_runtime::process::control::Control;
use fd::AsFd as _;

use crate::harness::{GUARD, peer, peer::scripts, sealed::request};

/// A borrowing view of one scoped UDP peer.
#[must_use = "call finish or stop to observe the script outcome"]
pub struct Script<'scope, T> {
    inner: scripts::Script<'scope, T>,
}

impl<T: Send> Script<'_, T> {
    pub fn with<R>(
        script: impl FnOnce(&Socket<'_>) -> T + Send,
        run: impl for<'scope> FnOnce(Script<'scope, T>) -> R,
    ) -> Result<R, peer::Spawn> {
        let socket = peer::bind((net::Ipv4Addr::LOCALHOST, 0).into(), socket::Kind::Dgram)
            .map_err(peer::Spawn::Io)?;
        let addr = peer::local(socket.as_fd()).map_err(peer::Spawn::Io)?;
        scripts::Script::with(
            addr,
            move |control| {
                let socket = Socket::new(socket, Some(control));
                Ok(script(&socket))
            },
            |inner| run(Script { inner }),
        )
    }
}

impl<T> Script<'_, T> {
    pub const fn addr(&self) -> net::SocketAddr {
        self.inner.addr
    }

    pub fn finish(self) -> Result<T, peer::Finish> {
        self.inner.finish()
    }

    pub fn stop(self) -> Result<T, peer::Finish> {
        self.inner.stop()
    }
}

#[derive(Debug)]
pub enum MtuError {
    Syscall(Errno),
    Invalid(i32),
}

pub struct Socket<'a>(peer::Socket<'a>);

impl<'a> Socket<'a> {
    pub fn bind(address: net::SocketAddr) -> Result<Self, peer::Error> {
        Ok(Self::new(peer::bind(address, socket::Kind::Dgram)?, None))
    }

    /// Consumes one loopback datagram socket, closing it if admission fails.
    pub fn try_adopt(socket: fd::OwnedFd) -> Result<Self, peer::Error> {
        Ok(Self::new(peer::adopt(socket, socket::Kind::Dgram)?, None))
    }

    fn new(socket: fd::OwnedFd, control: Option<Control<'a>>) -> Self {
        Self(peer::Socket::new(
            socket,
            control,
            None,
            control.and(Some(GUARD)),
        ))
    }

    pub fn loop_mtu(&self) -> Result<NonZero<u32>, MtuError> {
        let mtu = request::loop_mtu(self.as_fd()).map_err(MtuError::Syscall)?;
        u32::try_from(mtu)
            .ok()
            .and_then(NonZero::new)
            .ok_or(MtuError::Invalid(mtu))
    }

    pub fn recv(&self, output: &mut [u8]) -> Result<usize, peer::Error> {
        self.0.io::<_, false>(|| {
            Backend::recv::<0, Errno>(self.as_fd(), output).map(|bytes| bytes.len())
        })
    }

    pub fn recv_from(&self, output: &mut [u8]) -> Result<(usize, net::SocketAddr), peer::Error> {
        let mut address = addr::Storage::empty();
        let count = self.0.io::<_, false>(|| {
            Backend::recv_from::<Errno>(self.as_fd(), output, &mut address).map(|bytes| bytes.len())
        })?;
        Ok((count, address.to_std().map_err(peer::Error::Address)?))
    }

    pub fn send_to(&self, input: &[u8], target: net::SocketAddr) -> Result<usize, peer::Error> {
        let address = addr::Internet::from_std::<Backend>(&target);
        self.0.io::<_, true>(|| {
            Backend::send_to::<Errno>(self.as_fd(), input, address.as_addr())
                .map(|bytes| bytes.len())
        })
    }
}

impl<'a> ops::Deref for Socket<'a> {
    type Target = peer::Socket<'a>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl fd::AsFd for Socket<'_> {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.0.as_fd()
    }
}
