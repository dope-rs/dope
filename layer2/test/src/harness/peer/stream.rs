use std::{mem::MaybeUninit, net, ops, os::fd, time};

use dope_core::{
    Backend, Errno,
    dope_sys::{
        Nonblock,
        io::{
            fd::Fd as _,
            poll,
            socket::{self, Prepare as _, Socket as _, addr, msg, option::Source as _},
        },
    },
};
use dope_runtime::process::control::Control;
use fd::AsFd as _;

use crate::harness::{
    GUARD,
    peer::{Error, IO_TIMEOUT, Socket, scripts},
};

#[derive(Debug)]
pub struct Stream<'a>(Socket<'a>);

impl<'a> Stream<'a> {
    pub(super) fn connect(
        address: net::SocketAddr,
        source: Option<net::SocketAddr>,
        control: Option<Control<'a>>,
    ) -> Result<Self, Error> {
        scripts::check(control)?;
        let address = addr::Internet::from_std::<Backend>(&address);
        let socket =
            Backend::open(address.domain(), socket::Kind::Stream).map_err(Error::Create)?;
        let stream = Self::new(Backend::into_fd(socket), control)?;
        if let Some(source) = source {
            addr::Internet::from_std::<Backend>(&source)
                .as_addr()
                .apply::<Backend, { addr::BIND }>(stream.as_fd())?;
        }
        match address
            .as_addr()
            .apply::<Backend, { addr::CONNECT }>(stream.as_fd())
        {
            Ok(()) => {}
            Err(error) if error == Errno::IN_PROGRESS => {
                let ready = scripts::ready(
                    control,
                    poll::Entry::writable(stream.as_fd()),
                    time::Instant::now(),
                    Some(GUARD),
                )?
                .ok_or(Error::TimedOut)?;
                if let Some(error) = Backend::take_error(stream.as_fd())? {
                    return Err(Error::Syscall(error));
                }
                if ready & (libc::POLLHUP | libc::POLLERR) != 0 {
                    return Err(Error::ConnectEvents(ready));
                }
            }
            Err(error) => return Err(Error::Syscall(error)),
        }
        Ok(stream)
    }

    pub(super) fn new(socket: fd::OwnedFd, control: Option<Control<'a>>) -> Result<Self, Error> {
        Backend::update::<Nonblock>(socket.as_fd())
            .map_err(socket::Setup::nonblock)
            .map_err(Error::Setup)?;
        let timeout = if control.is_some() {
            Backend::set_option::<Errno>(socket.as_fd(), libc::IPPROTO_TCP, libc::TCP_NODELAY, &1)?;
            Some(IO_TIMEOUT)
        } else {
            None
        };
        Ok(Self(Socket::new(socket, control, timeout, timeout)))
    }

    pub fn shutdown(&self, how: net::Shutdown) -> Result<(), Error> {
        let how = match how {
            net::Shutdown::Read => socket::How::READ,
            net::Shutdown::Write => socket::How::WRITE,
            net::Shutdown::Both => socket::How::BOTH,
        };
        Backend::shutdown(self.as_fd(), how)
    }

    pub fn peer_addr(&self) -> Result<net::SocketAddr, Error> {
        let mut address = addr::Storage::empty();
        Backend::peer_addr::<Errno>(self.as_fd(), &mut address)?;
        address.to_std().map_err(Error::Address)
    }

    pub fn set_nodelay(&self, value: bool) -> Result<(), Error> {
        Backend::set_option(
            self.as_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            &i32::from(value),
        )
    }

    pub fn read(&self, output: &mut [u8]) -> Result<usize, Error> {
        if output.is_empty() {
            return Ok(0);
        }
        self.0.receive::<0>(output)
    }

    pub fn peek(&self, output: &mut [u8]) -> Result<usize, Error> {
        if output.is_empty() {
            return Ok(0);
        }
        self.0.receive::<{ libc::MSG_PEEK }>(output)
    }

    pub fn write(&self, input: &[u8]) -> Result<usize, Error> {
        if input.is_empty() {
            return Ok(0);
        }
        self.0.io::<_, true>(|| {
            Backend::send_quiet::<Errno>(self.as_fd(), input).map(|bytes| bytes.len())
        })
    }

    /// Sends up to eight slices together, capped at the native completion limit.
    pub fn writev(&self, input: &[&[u8]]) -> Result<usize, Error> {
        let mut header = MaybeUninit::uninit();
        let mut vectors = [msg::Iovec::empty(); 8];
        let Some(message) =
            msg::Message::try_prefix::<Backend, 8>(&mut header, &mut vectors, input)
                .map_err(Error::Vectors)?
        else {
            return Ok(0);
        };
        let pending = socket::Pending::<()>::message(message);
        self.0.io::<_, true>(|| {
            pending
                .send::<Backend, Errno, { libc::MSG_NOSIGNAL }>(self.as_fd())
                .map(|count| count.get() as usize)
        })
    }

    pub fn read_exact(&self, mut output: &mut [u8]) -> Result<(), Error> {
        while !output.is_empty() {
            let count = self.read(output)?;
            if count == 0 {
                return Err(Error::UnexpectedEof);
            }
            output = &mut output[count..];
        }
        Ok(())
    }

    pub fn write_all(&self, mut input: &[u8]) -> Result<(), Error> {
        while !input.is_empty() {
            let count = self.write(input)?;
            if count == 0 {
                return Err(Error::WriteZero);
            }
            input = &input[count..];
        }
        Ok(())
    }

    pub fn read_to_end(&self, output: &mut Vec<u8>) -> Result<usize, Error> {
        let start = output.len();
        let mut bytes = [0; 4096];
        loop {
            let count = self.read(&mut bytes)?;
            if count == 0 {
                return Ok(output.len() - start);
            }
            output.extend_from_slice(&bytes[..count]);
        }
    }
}

impl<'a> ops::Deref for Stream<'a> {
    type Target = Socket<'a>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl fd::AsFd for Stream<'_> {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.0.as_fd()
    }
}
