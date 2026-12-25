use crate::socket::{self, install, option};
use std::{
    net, num,
    os::fd::{self, AsFd as _},
};

/// the listeners of one address, and the address with its port
type Open = (socket::Doors, net::SocketAddr);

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

    /// a line of guests for each of `count` workers, or one for all where the kernel does not spread them
    pub fn each(
        self,
        address: net::SocketAddr,
        count: num::NonZeroUsize,
    ) -> Result<Open, install::Error> {
        self.crowd::<false>(address, count)
    }

    /// listeners for several addresses, in order; one may cover another on its port, as `[::]` does `0.0.0.0`
    pub fn all(
        self,
        list: &[net::SocketAddr],
        count: num::NonZeroUsize,
    ) -> Result<Vec<Open>, (net::SocketAddr, install::Error)> {
        use dope_sys::socket::Prepare as _;
        let mut order: Vec<_> = list.iter().copied().enumerate().collect();
        // widest first: it keeps other servers out of the addresses it covers
        order.sort_by_key(|entry| width(entry.1.ip()));
        if native::Host::NESTS {
            // closest first: the wider ones join it
            order.reverse();
        }
        let mut open = Vec::with_capacity(list.len());
        for (at, address) in order {
            let doors = if native::Host::NESTS {
                self.crowd::<false>(address, count)
            } else {
                self.beside(&open, address, count)
            };
            open.push((at, doors.map_err(|cause| (address, cause))?));
        }
        open.sort_by_key(|entry| entry.0);
        Ok(open.into_iter().map(|entry| entry.1).collect())
    }

    fn beside(
        self,
        open: &[(usize, Open)],
        address: net::SocketAddr,
        count: num::NonZeroUsize,
    ) -> Result<Open, install::Error> {
        let mut joins = false;
        for (_, (wide, local)) in open {
            if wide.is_near(*local, address) {
                for file in wide.files() {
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
    ) -> Result<Open, install::Error> {
        use dope_sys::socket::Prepare as _;
        let (first, local) = self.wait::<MORE>(address)?;
        let doors = match count.get() {
            1 => socket::Doors::Each(vec![first]),
            _ if !native::Host::SPREADS => socket::Doors::One(first),
            count => {
                // only once it listens: sockets that are just bound do not see each other
                socket::enable::<true>(first.as_fd())?;
                let mut files = Vec::with_capacity(count);
                files.push(first);
                for _ in 1..count {
                    files.push(self.stand::<true>(local)?.0);
                }
                socket::Doors::Each(files)
            }
        };
        Ok((doors, local))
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
