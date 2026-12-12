pub mod adopt;
pub mod receive;
pub mod slot;

mod error;

use std::{mem, net, os::fd};

use dope_sys::{
    Errno, engine,
    io::socket::{Kind, Prepare, addr, option},
    kernel,
};
pub use error::Error;
use fd::AsFd as _;
use option::Source as _;
use socket::option::Set;

use crate::{
    driver::{self, route::indices::SlotIndex},
    io::{
        datagram,
        fd::handles::{Datagram, Descriptor, OwnedSlot},
        socket,
    },
};

/// Operating-system operation that failed while bootstrapping a descriptor.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Operation {
    Socket,
    ReuseAddress,
    ReusePort,
    FastOpen,
    DontFragment,
    NoDelay,
    Bind,
    Listen,
    Validate,
}

pub struct Install<'borrow, 'd> {
    driver: &'borrow mut driver::Local<'d>,
    reservation: slot::Reserved<'d>,
}

fn reserve<'d, 'a>(driver: &'a mut driver::Local<'d>) -> Result<Install<'a, 'd>, Error> {
    Ok(Install {
        reservation: slot::Reserved::try_new(driver.driver_ref()).map_err(Error::Slot)?,
        driver,
    })
}

fn reserve_datagram<'d, 'a>(
    driver: &'a mut driver::Local<'d>,
) -> Result<(Install<'a, 'd>, receive::Capacity<'d>), Error> {
    let capacity = receive::Capacity::try_new(driver.driver_ref()).map_err(Error::Receive)?;
    Ok((reserve(driver)?, capacity))
}

pub(in crate::io::socket) fn bound<A: socket::Bind<P>, P>(
    addr: &A,
    kind: Kind,
    policy: &P,
) -> Result<socket::Handle, Error> {
    let tuning = A::admit(policy)?;
    let domain = addr.stream_spec().domain();
    let handle = socket::Handle::new(crate::Backend::open(domain, kind).map_err(Error::create)?);
    addr.tune(handle.owned().as_fd(), policy, tuning)?;
    handle
        .bind(addr)
        .map_err(|errno| Error::syscall(Operation::Bind, errno))?;
    Ok(handle)
}

pub(in crate::io::socket) fn listen(
    handle: &socket::Handle,
    depth: socket::Backlog,
    options: &Set,
) -> Result<bool, Error> {
    let delay = crate::Backend::INHERIT_NODELAY
        .then(|| options.no_delay())
        .flatten();
    if let Some(value) = delay {
        crate::Backend::set(handle.owned().as_fd(), option::Kind::NoDelay, &value)
            .map_err(|errno| Error::syscall(Operation::NoDelay, errno))?;
    }
    handle
        .listen(depth.get())
        .map_err(|errno| Error::syscall(Operation::Listen, errno))?;
    Ok(delay.is_some())
}

pub(in crate::io::socket) fn local<A: socket::Prepared>(
    addr: &A,
    handle: &socket::Handle,
) -> Result<A::Local, Error> {
    addr.local(handle.owned().as_fd())
        .map_err(Error::LocalAddress)?
        .map_err(Error::Address)
}

impl<'d> Install<'_, 'd> {
    fn adopt(file: fd::OwnedFd, kind: Kind) -> Result<socket::Handle, Error> {
        let handle = socket::Handle::new(crate::Backend::adopt(file).map_err(Error::Setup)?);
        let actual =
            crate::Backend::kind::<Errno>(handle.owned().as_fd()).map_err(Error::validate)?;
        match kind {
            Kind::Stream if !actual.is_stream() => {
                return Err(Error::Adopt(adopt::Error::StreamKind {
                    actual: actual.raw(),
                }));
            }
            Kind::Dgram if !actual.is_datagram() => {
                return Err(Error::Adopt(adopt::Error::DatagramKind {
                    actual: actual.raw(),
                }));
            }
            Kind::Stream | Kind::Dgram => {}
        }
        Ok(handle)
    }

    fn finish(self, handle: socket::Handle) -> Result<(Descriptor<'d>, net::SocketAddr), Error> {
        let local = socket::View::local(handle.owned().as_fd(), &mut addr::Storage::empty())
            .map_err(Error::LocalAddress)?
            .into_std()
            .map_err(Error::Address)?;
        Ok((self.install(handle.into_inner())?, local))
    }

    fn install<H>(self, handle: H) -> Result<Descriptor<'d>, Error>
    where
        crate::Engine: engine::Install<
                OwnedSlot,
                H,
                Error = <crate::Backend as kernel::Source>::Install<SlotIndex>,
            >,
    {
        self.driver
            .install(self.reservation, handle)
            .map_err(Error::Fixed)
    }
}

const _: () = {
    assert!(
        mem::size_of::<Install<'static, 'static>>()
            == mem::size_of::<usize>() + mem::size_of::<slot::Reserved<'static>>()
    );
    assert!(mem::align_of::<Install<'static, 'static>>() == mem::align_of::<usize>());
};

impl<'d> Install<'_, 'd> {
    pub fn bind_stream<A: socket::Bind<P>, P>(
        driver: &mut driver::Local<'d>,
        addr: &A,
        depth: socket::Backlog,
        policy: &P,
        options: &mut Set,
    ) -> Result<(Descriptor<'d>, A::Local), Error> {
        let entry = reserve(driver)?;
        let handle = bound(addr, Kind::Stream, policy)?;
        let inherit = listen(&handle, depth, options)?;
        let local = local(addr, &handle)?;
        let fd = entry.install(handle.into_inner())?;
        if inherit {
            options.clear_delay();
        }
        Ok((fd, local))
    }

    pub fn adopt_stream(
        driver: &mut driver::Local<'d>,
        fd: fd::OwnedFd,
    ) -> Result<(Descriptor<'d>, net::SocketAddr), Error> {
        let entry = reserve(driver)?;
        let handle = Self::adopt(fd, Kind::Stream)?;
        if !crate::Backend::is_listening(handle.owned().as_fd()).map_err(Error::Listening)? {
            return Err(Error::Adopt(adopt::Error::ListenerState { actual: 0 }));
        }
        entry.finish(handle)
    }

    /// Installs an owned listener without rechecking its established socket role.
    pub fn adopt_bound<F: socket::Prepared>(
        driver: &mut driver::Local<'d>,
        listener: socket::Listener<F>,
    ) -> Result<(Descriptor<'d>, F::Local), Error> {
        let entry = reserve(driver)?;
        let (file, local) = listener.into_parts();
        let handle = crate::Backend::prepare(file).map_err(Error::Setup)?;
        Ok((entry.install(handle)?, local))
    }

    pub fn adopt_udp(
        driver: &mut driver::Local<'d>,
        fd: fd::OwnedFd,
    ) -> Result<(Datagram<'d>, net::SocketAddr), Error> {
        let (entry, capacity) = reserve_datagram(driver)?;
        let handle = Self::adopt(fd, Kind::Dgram)?;
        let (fd, addr) = entry.finish(handle)?;
        Ok((Datagram::new(fd, capacity), addr))
    }

    /// Installs a routed datagram lease with its established socket role.
    pub fn adopt_routed<'g: 'd>(
        driver: &mut driver::Local<'d>,
        socket: datagram::Lease<'g>,
    ) -> Result<(Datagram<'d>, net::SocketAddr), Error> {
        let (entry, capacity) = reserve_datagram(driver)?;
        let (handle, local) = socket.into_parts();
        let fd = entry.install(handle)?;
        Ok((Datagram::new(fd, capacity), local))
    }

    pub fn bind_udp<const UNFRAGMENTED: bool>(
        driver: &mut driver::Local<'d>,
        addr: net::SocketAddr,
        config: socket::Config<UNFRAGMENTED>,
    ) -> Result<(Datagram<'d>, net::SocketAddr), Error> {
        let (entry, capacity) = reserve_datagram(driver)?;
        let handle = bound(&socket::Inet::from(&addr), Kind::Dgram, &config)?;
        let (fd, addr) = entry.finish(handle)?;
        Ok((Datagram::new(fd, capacity), addr))
    }
}
