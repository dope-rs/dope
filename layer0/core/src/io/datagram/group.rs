use std::{cell, marker, mem, net, os::fd};

use dope_sys::io::socket::{
    Domain, Kind, Prepare, Reuse, addr,
    option::Source as _,
    route::{self, Attach, Source as _, count},
};
use o3::alloc::VecExt as _;

use crate::{
    Backend,
    io::{
        datagram::{Error, Lease, Operation},
        socket,
    },
};

/// A completely installed dense UDP routing group.
pub struct Group {
    count: count::Count,
    sockets: Vec<socket::Handle>,
    local: net::SocketAddr,
    ready: <Backend as route::Source>::Ready,
    thread: marker::PhantomData<cell::Cell<()>>,
}

impl<R> Group
where
    Backend: route::Source<Ready = R>,
{
    pub fn bind<const UNFRAGMENTED: bool>(
        addr: net::SocketAddr,
        plan: route::Plan,
    ) -> Result<Self, Error> {
        let mut storage = Backend::STORAGE;
        let (ref mut install, ready) =
            Backend::try_prepare(&mut storage, plan).map_err(|plan| Error::Unsupported {
                address: addr,
                plan,
            })?;
        let count = plan.count();
        let first = Self::try_open::<UNFRAGMENTED>(addr)?;
        Attach::try_attach(install, fd::AsFd::as_fd(first.owned())).map_err(Error::install)?;
        Attach::try_filter(install, count::Index::ZERO, fd::AsFd::as_fd(first.owned()))
            .map_err(Error::install)?;
        let failed = |errno| Error::syscall(Operation::Bind, errno);
        first.bind(&socket::Inet::from(&addr)).map_err(failed)?;
        let addr = socket::View::local(fd::AsFd::as_fd(first.owned()), &mut addr::Storage::empty())
            .map_err(Error::LocalAddress)?
            .into_std()
            .map_err(Error::Address)?;
        let bound = socket::Inet::from(&addr);
        let mut sockets = Vec::try_new(usize::from(count.encode())).map_err(Error::Allocation)?;
        sockets.push(first);
        for index in count.indices().skip(1) {
            let socket = Self::try_open::<UNFRAGMENTED>(addr)?;
            Attach::try_filter(install, index, fd::AsFd::as_fd(socket.owned()))
                .map_err(Error::install)?;
            socket.bind(&bound).map_err(failed)?;
            sockets.push(socket);
        }
        Ok(Self {
            count,
            sockets,
            local: addr,
            ready,
            thread: marker::PhantomData,
        })
    }
}

impl Group {
    fn try_open<const UNFRAGMENTED: bool>(addr: net::SocketAddr) -> Result<socket::Handle, Error> {
        let file = <Backend as Prepare>::open(Domain::for_addr(&addr), Kind::Dgram)
            .map_err(Error::Create)?;
        let handle = socket::Handle::new(file);
        let socket = fd::AsFd::as_fd(handle.owned());
        if UNFRAGMENTED {
            Backend::dont_frag(socket, addr.is_ipv6())
                .map_err(|errno| Error::syscall(Operation::DontFragment, errno))?;
        }
        Backend::set_reuse::<crate::Errno>(socket, Reuse::Port)
            .map_err(|errno| Error::syscall(Operation::ReusePort, errno))?;
        Ok(handle)
    }

    pub const fn local_addr(&self) -> net::SocketAddr {
        self.local
    }

    pub fn entries(&mut self) -> impl ExactSizeIterator<Item = (count::Index, Lease<'_>)> {
        let local = &self.local;
        let ready = &self.ready;
        self.count
            .indices()
            .zip(&mut self.sockets)
            .map(move |(index, socket)| {
                (
                    index,
                    Lease {
                        socket: Backend::lease(ready, fd::AsFd::as_fd(socket.owned())),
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
