use crate::socket::{self, install, option};
use std::{
    net, num,
    os::fd::{self, AsFd as _},
};

/// how a listener is opened
#[derive(Clone, Copy)]
pub struct Door<'a> {
    pub depth: socket::Backlog,
    pub options: &'a option::Set,
}

impl Door<'_> {
    /// one listener that shares its address with nobody
    pub fn open(
        self,
        address: net::SocketAddr,
    ) -> Result<(fd::OwnedFd, net::SocketAddr), install::Error> {
        self.wait::<false>(address)
    }

    /// one listener per worker; the kernel spreads connections among them
    pub fn each(
        self,
        address: net::SocketAddr,
        count: num::NonZeroUsize,
    ) -> Result<socket::Doors, install::Error> {
        self.crowd::<false>(address, count)
    }

    /// listeners for several addresses, in order; one may cover another on its port, as `[::]` does `0.0.0.0`
    pub fn all(
        self,
        list: &[net::SocketAddr],
        count: num::NonZeroUsize,
    ) -> Result<Vec<socket::Doors>, (net::SocketAddr, install::Error)> {
        let mut order: Vec<_> = list.iter().copied().enumerate().collect();
        // widest first: it keeps other servers out of the addresses it covers
        order.sort_by_key(|entry| width(entry.1.ip()));
        let mut open = Vec::with_capacity(list.len());
        for (at, address) in order {
            let doors = self.beside(&open, address, count);
            open.push((at, doors.map_err(|cause| (address, cause))?));
        }
        open.sort_by_key(|entry| entry.0);
        Ok(open.into_iter().map(|entry| entry.1).collect())
    }

    fn beside(
        self,
        open: &[(usize, socket::Doors)],
        address: net::SocketAddr,
        count: num::NonZeroUsize,
    ) -> Result<socket::Doors, install::Error> {
        let mut joins = false;
        for (_, wide) in open {
            if wide.is_near(address) {
                for file in &wide.files {
                    socket::enable::<true>(file.as_fd())?;
                }
                joins = true;
            }
        }
        if joins {
            self.crowd::<true>(address, count)
        } else {
            self.crowd::<false>(address, count)
        }
    }

    /// `MORE`: next to a listener of this server that covers the address
    fn crowd<const MORE: bool>(
        self,
        address: net::SocketAddr,
        count: num::NonZeroUsize,
    ) -> Result<socket::Doors, install::Error> {
        let (first, local) = self.wait::<MORE>(address)?;
        if count.get() > 1 {
            // only once it listens: sockets that are just bound do not see each other
            socket::enable::<true>(first.as_fd())?;
        }
        let mut files = Vec::with_capacity(count.get());
        files.push(first);
        for _ in 1..count.get() {
            files.push(self.stand::<true>(local)?.0);
        }
        Ok(socket::Doors { files, local })
    }

    fn wait<const MORE: bool>(
        self,
        address: net::SocketAddr,
    ) -> Result<(fd::OwnedFd, net::SocketAddr), install::Error> {
        use crate::socket::Patience;
        let patience = Patience::new();
        loop {
            match self.stand::<MORE>(address) {
                Ok(door) => return Ok(door),
                Err(cause) => patience.wait(cause)?,
            }
        }
    }

    fn stand<const MORE: bool>(
        self,
        address: net::SocketAddr,
    ) -> Result<(fd::OwnedFd, net::SocketAddr), install::Error> {
        use crate::socket::{bind, local, open};
        use dope_sys::socket::{Kind, addr::Internet};
        let address = Internet::from(&address);
        let file = open(address.domain(), Kind::Stream)?;
        let fd = file.as_fd();
        socket::enable::<false>(fd)?;
        if MORE {
            socket::enable::<true>(fd)?;
        }
        bind(fd, address.as_addr())?;
        let local = local(fd)?;
        self.depth.listen(fd, self.options)?;
        Ok((file, local))
    }
}

/// wildcards sort before the addresses they cover
fn width(ip: net::IpAddr) -> u8 {
    match ip {
        net::IpAddr::V6(ip) if ip.is_unspecified() => 0,
        net::IpAddr::V4(ip) if ip.is_unspecified() => 1,
        _ => 2,
    }
}
