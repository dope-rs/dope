pub mod receive;
pub mod slot;

mod error;

use std::{mem, net, os::fd};

use dope_sys::{
    engine,
    io::socket::{Kind, Prepare, addr, option, route::Source},
};
pub use error::Error;
use fd::AsFd as _;
use option::Source as _;
use socket::{addr::prepared::Open, option::Set};

use crate::{
    driver,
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
    Duplicate,
    SendBuffer,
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

fn bound<A: socket::Prepared + Open<P>, P>(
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

pub(in crate::io::socket) fn listening<A: socket::Bind<P>, P>(
    addr: &A,
    depth: socket::Backlog,
    policy: &P,
    options: &Set,
) -> Result<(socket::Handle, A::Local, bool), Error> {
    let handle = bound(addr, Kind::Stream, policy)?;
    let delay = crate::Backend::INHERIT_NODELAY
        .then(|| options.no_delay())
        .flatten();
    if let Some(value) = delay {
        crate::Backend::set(handle.owned().as_fd(), option::Kind::NO_DELAY, &value)
            .map_err(|errno| Error::syscall(Operation::NoDelay, errno))?;
    }
    handle
        .listen(depth.get())
        .map_err(|errno| Error::syscall(Operation::Listen, errno))?;
    let local = addr
        .local(handle.owned().as_fd())
        .map_err(Error::LocalAddress)?
        .map_err(Error::Address)?;
    Ok((handle, local, delay.is_some()))
}

impl<'d> Install<'_, 'd> {
    fn inet(
        handle: socket::Handle,
    ) -> Result<(<crate::Backend as Prepare>::Handle, net::SocketAddr), Error> {
        let local = socket::View::local(handle.owned().as_fd(), &mut addr::Storage::empty())
            .map_err(Error::LocalAddress)?
            .into_std()?;
        Ok((handle.into_inner(), local))
    }

    fn datagram<H>(
        (entry, capacity): (Self, receive::Capacity<'d>),
        (handle, local): (H, net::SocketAddr),
    ) -> Result<(Datagram<'d>, net::SocketAddr), Error>
    where
        crate::Engine: engine::Install<OwnedSlot, H, Error = crate::Update>,
    {
        Ok((Datagram::new(entry.install(handle)?, capacity), local))
    }

    fn install<H>(self, handle: H) -> Result<Descriptor<'d>, Error>
    where
        crate::Engine: engine::Install<OwnedSlot, H, Error = crate::Update>,
    {
        let slot = OwnedSlot::from(self.reservation.slot());
        engine::Install::install(&mut *self.driver.backend, slot, handle).map_err(Error::Fixed)?;
        let (driver, slot) = self.reservation.commit();
        Ok(Descriptor::from_slot(slot, driver))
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
        let (handle, local, inherit) = listening(addr, depth, policy, options)?;
        let fd = entry.install(handle.into_inner())?;
        if inherit {
            options.clear_delay();
        }
        Ok((fd, local))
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

    /// Installs a routed datagram lease with its established socket role.
    pub fn adopt_routed<'g: 'd>(
        driver: &mut driver::Local<'d>,
        socket: datagram::Lease<'g>,
    ) -> Result<(Datagram<'d>, net::SocketAddr), Error> {
        let reserved = reserve_datagram(driver)?;
        let (file, local) = socket.into_parts();
        let lease = crate::Backend::try_lease(file)
            .map_err(|errno| Error::syscall(Operation::Duplicate, errno))?;
        Install::datagram(reserved, (lease, local))
    }

    pub fn bind_udp<const UNFRAGMENTED: bool>(
        driver: &mut driver::Local<'d>,
        addr: net::SocketAddr,
        config: socket::Config<UNFRAGMENTED, ()>,
    ) -> Result<(Datagram<'d>, net::SocketAddr), Error> {
        let reserved = reserve_datagram(driver)?;
        let handle = bound(&socket::Inet::from(&addr), Kind::Dgram, &config)?;
        Install::datagram(reserved, Self::inet(handle)?)
    }
}
