use std::{cell, convert::Infallible, marker, mem, net, os::fd};

use dope_sys::io::socket::{
    Domain, Kind, Prepare, Reuse, addr,
    option::Source as _,
    route::{Attach, Source as _, count},
};
use o3::alloc::Global;

use crate::{
    Backend,
    io::{
        datagram::{Error, Lease, Operation, Steering},
        socket,
    },
};

/// A completely installed dense UDP routing group.
pub struct Group {
    count: count::Count,
    sockets: Vec<socket::Handle>,
    local: net::SocketAddr,
    thread: marker::PhantomData<cell::Cell<()>>,
}

impl Group {
    pub fn bind<const UNFRAGMENTED: bool>(
        addr: net::SocketAddr,
        steering: impl Steering,
    ) -> Result<Self, Error> {
        let (count, plan) = steering.selection();
        let Some(plan) = plan else {
            return Self::try_bind::<UNFRAGMENTED>(addr, count, None::<Infallible>);
        };
        let mut storage = Backend::STORAGE;
        let install = Backend::try_prepare(&mut storage, plan)
            .map(Some)
            .map_err(|plan| Error::Unsupported {
                address: addr,
                plan,
            })?;
        Self::try_bind::<UNFRAGMENTED>(addr, count, install)
    }

    fn try_bind<const UNFRAGMENTED: bool>(
        addr: net::SocketAddr,
        count: count::Count,
        mut install: Option<impl Attach>,
    ) -> Result<Self, Error> {
        let first = Self::try_open::<UNFRAGMENTED>(addr)?;
        if let Some(program) = &mut install {
            let file = fd::AsFd::as_fd(first.owned());
            program.try_attach(file).map_err(Error::install)?;
            program
                .try_filter(count::Index::ZERO, file)
                .map_err(Error::install)?;
        }
        let failed = |errno| Error::syscall(Operation::Bind, errno);
        first.bind(&socket::Inet::from(&addr)).map_err(failed)?;
        let addr = socket::View::local(fd::AsFd::as_fd(first.owned()), &mut addr::Storage::empty())
            .map_err(Error::LocalAddress)?
            .into_std()
            .map_err(Error::Address)?;
        let bound = socket::Inet::from(&addr);
        let mut sockets = Global
            .try_vec(usize::from(count.encode()))
            .map_err(Error::Allocation)?;
        sockets.push(first);
        for index in count.indices().skip(1) {
            let socket = Self::try_open::<UNFRAGMENTED>(addr)?;
            if let Some(program) = &mut install {
                program
                    .try_filter(index, fd::AsFd::as_fd(socket.owned()))
                    .map_err(Error::install)?;
            }
            socket.bind(&bound).map_err(failed)?;
            sockets.push(socket);
        }
        Ok(Self {
            count,
            sockets,
            local: addr,
            thread: marker::PhantomData,
        })
    }

    fn try_open<const UNFRAGMENTED: bool>(addr: net::SocketAddr) -> Result<socket::Handle, Error> {
        let file = <Backend as Prepare>::open(Domain::for_addr(&addr), Kind::Dgram)
            .map_err(Error::Create)?;
        let handle = socket::Handle::new(file);
        let socket = fd::AsFd::as_fd(handle.owned());
        if UNFRAGMENTED {
            socket::Inet::try_unfrag(
                socket,
                addr.is_ipv6(),
                Operation::DontFragment,
                Operation::SendBuffer,
            )
            .map_err(|(op, errno)| Error::syscall(op, errno))?;
        }
        Backend::set_reuse::<crate::Errno>(socket, Reuse::Port)
            .map_err(|errno| Error::syscall(Operation::ReusePort, errno))?;
        Ok(handle)
    }

    pub const fn local_addr(&self) -> net::SocketAddr {
        self.local
    }

    pub fn sockets(&self) -> impl ExactSizeIterator<Item = fd::BorrowedFd<'_>> {
        self.sockets
            .iter()
            .map(|socket| fd::AsFd::as_fd(socket.owned()))
    }

    pub fn entries(&mut self) -> impl ExactSizeIterator<Item = (count::Index, Lease<'_>)> {
        let local = &self.local;
        self.count
            .indices()
            .zip(&mut self.sockets)
            .map(move |(index, socket)| {
                (
                    index,
                    Lease {
                        socket: fd::AsFd::as_fd(socket.owned()),
                        local,
                        thread: marker::PhantomData,
                    },
                )
            })
    }
}

const _: () = {
    assert!(mem::size_of::<Group>() == 64);
    assert!(mem::align_of::<Group>() == mem::align_of::<usize>());
};
