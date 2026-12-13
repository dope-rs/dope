use std::{net, os::fd};

use dope_sys::{
    Errno,
    io::socket::{self, Socket as _, addr},
};
pub(crate) use loopback::Loopback;
pub(crate) use pair::Pair;

use crate::Backend;

mod loopback;
mod pair;

fn bind(kind: libc::c_int) -> Result<fd::OwnedFd, Errno> {
    let address = addr::Internet::from_std::<Backend>(
        &net::SocketAddrV4::new(net::Ipv4Addr::LOCALHOST, 0).into(),
    );
    let file = Backend::socket(socket::Domain::Inet4.raw(), kind)?;
    address
        .as_addr()
        .apply::<Backend, { addr::BIND }>(fd::AsFd::as_fd(&file))?;
    Ok(file)
}
