use std::{mem::MaybeUninit, net, os::fd};

use dope_sys::{
    Errno,
    io::socket::{Domain, Fresh, Prepare, addr, option::Source as _},
};

use crate::{
    Backend,
    io::datagram::payload,
    io::socket::{
        self, Bind, BindError, Config, Prepared, StreamSpec,
        addr::prepared,
        install::{Error, Operation},
    },
};

#[derive(Clone, Copy)]
pub struct Inet {
    native: addr::Internet,
}

/// An affine TCP listener retaining its established role and local address.
#[must_use]
pub struct Listener<F: Prepared = Inet> {
    fd: Fresh<Backend>,
    local: F::Local,
}

impl Listener {
    /// Creates a listening TCP socket before it is transferred to a driver.
    pub fn bind(addr: net::SocketAddr) -> Result<Self, BindError> {
        let fd = Self::open(&Inet::from(&addr))?;
        let local = fd
            .local(&mut addr::Storage::empty())
            .map_err(BindError::LocalAddress)?
            .into_std()
            .map_err(BindError::Address)?;
        Ok(Self { fd, local })
    }
}

impl<F: Prepared> Listener<F> {
    pub(in crate::io::socket) fn open(address: &F) -> Result<Fresh<Backend>, BindError> {
        let fd = Fresh::open(address.stream_spec().domain()).map_err(BindError::Socket)?;
        fd.bind(address.view().native()).map_err(BindError::Bind)?;
        fd.listen().map_err(BindError::Listen)?;
        Ok(fd)
    }

    pub(in crate::io::socket) const fn new(fd: Fresh<Backend>, local: F::Local) -> Self {
        Self { fd, local }
    }

    pub const fn local_addr(&self) -> F::Local {
        self.local
    }

    pub(in crate::io::socket) fn into_parts(self) -> (Fresh<Backend>, F::Local) {
        (self.fd, self.local)
    }
}

impl Inet {
    fn try_ip<const UNFRAGMENTED: bool>(
        &self,
        fd: fd::BorrowedFd<'_>,
        reuse: Option<socket::Reuse>,
    ) -> Result<(), Error> {
        socket::try_reuse(fd, reuse).map_err(Error::reuse)?;
        if UNFRAGMENTED {
            let ipv6 = matches!(self.native.domain(), Domain::Inet6);
            Self::try_unfrag(fd, ipv6, Operation::DontFragment, Operation::SendBuffer)
                .map_err(|(op, errno)| Error::syscall(op, errno))?;
        }
        Ok(())
    }

    pub(in crate::io) fn try_unfrag<O>(
        fd: fd::BorrowedFd<'_>,
        ipv6: bool,
        df: O,
        room: O,
    ) -> Result<(), (O, Errno)> {
        Backend::dont_frag(fd, ipv6).map_err(|errno| (df, errno))?;
        let extent = if ipv6 { payload::IPV6 } else { payload::IPV4 };
        Backend::send_room(fd, extent).map_err(|errno| (room, errno))
    }

    pub fn from_std<'out>(
        address: &net::SocketAddr,
        out: &'out mut MaybeUninit<Self>,
    ) -> &'out mut Self {
        out.write(Self {
            native: addr::Internet::from_std::<Backend>(address),
        })
    }
}

impl From<&net::SocketAddr> for Inet {
    fn from(address: &net::SocketAddr) -> Self {
        *Self::from_std(address, &mut MaybeUninit::uninit())
    }
}

impl<'a> From<&'a Inet> for addr::Addr<'a> {
    fn from(addr: &'a Inet) -> Self {
        addr.view().native()
    }
}

impl prepared::Sealed for Inet {
    fn local(
        &self,
        fd: fd::BorrowedFd<'_>,
    ) -> Result<Result<net::SocketAddr, addr::Error>, addr::Local<Errno>> {
        Ok(prepared::View::local(fd, &mut addr::Storage::empty())?.into_std())
    }
}

impl Prepared for Inet {
    type Local = net::SocketAddr;

    fn view(&self) -> prepared::View<'_> {
        prepared::View(self.native.as_addr())
    }

    fn stream_spec(&self) -> StreamSpec {
        StreamSpec(self.native.domain())
    }
}

impl<const UNFRAGMENTED: bool> prepared::Open<Config<UNFRAGMENTED>> for Inet {
    type Tuning = Option<<Backend as Prepare>::Fast>;

    fn admit(config: &Config<UNFRAGMENTED>) -> Result<Self::Tuning, Error> {
        Backend::fast_open(config.fast_open.map(Into::into))
            .map_err(|error| Error::FastOpen(error.0))
    }

    fn tune(
        &self,
        fd: fd::BorrowedFd<'_>,
        config: &Config<UNFRAGMENTED>,
        fast: Self::Tuning,
    ) -> Result<(), Error> {
        self.try_ip::<UNFRAGMENTED>(fd, config.reuse)?;
        hasten(fd, fast)
    }
}

impl<const UNFRAGMENTED: bool> prepared::Open<Config<UNFRAGMENTED, ()>> for Inet {
    type Tuning = ();

    fn admit(_: &Config<UNFRAGMENTED, ()>) -> Result<(), Error> {
        Ok(())
    }

    fn tune(
        &self,
        fd: fd::BorrowedFd<'_>,
        config: &Config<UNFRAGMENTED, ()>,
        (): (),
    ) -> Result<(), Error> {
        self.try_ip::<UNFRAGMENTED>(fd, config.reuse)
    }
}

fn hasten<F>(fd: fd::BorrowedFd<'_>, fast: Option<F>) -> Result<(), Error>
where
    Backend: Prepare<Fast = F>,
{
    if let Some(fast) = fast {
        Backend::set_fast(fd, fast).map_err(|errno| Error::syscall(Operation::FastOpen, errno))?;
    }
    Ok(())
}

impl<const UNFRAGMENTED: bool> Bind<Config<UNFRAGMENTED>> for Inet {}

const _: () = assert!(size_of::<Inet>() <= 32);

impl Inet {
    /// Connects the caller's existing socket to this retained address.
    pub fn try_connect(&self, fd: fd::BorrowedFd<'_>) -> Result<(), crate::Errno> {
        self.view().native().apply::<Backend, { addr::CONNECT }>(fd)
    }
}
