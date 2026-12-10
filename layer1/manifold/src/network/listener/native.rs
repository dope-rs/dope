use crate::{
    app::creation,
    network::{
        conn::setup,
        listener::{config, runtime::accept},
    },
};
use dope_core::driver::{self, route::Identity};
use std::net::SocketAddr;

pub struct Fixed;
pub struct Ordinary;
pub trait Policy: accept::raw::Source {
    const ORDINARY: bool;
    type Connection<'d>: setup::Native<'d>;
}
pub trait Listen<T: dope_net::Listen>: Policy {
    fn bind<'d, ID: Identity>(
        driver: &mut driver::Local<'d>,
        config: &config::Prepared<T>,
        bound: Option<T::BoundListener>,
        permit: Self::Reservation<'d, ID>,
    ) -> Result<(Self::Listener<'d, ID>, SocketAddr), creation::Error>;
}

use crate::network::Setup;
use dope_core::io::socket;
use dope_net::{Transport, tcp::Tcp};
impl Policy for Fixed {
    const ORDINARY: bool = false;
    type Connection<'d> = Setup<'d>;
}
impl Policy for Ordinary {
    const ORDINARY: bool = true;
    type Connection<'d> = setup::Owned<'d>;
}
impl<T: dope_net::Listen> Listen<T> for Fixed {
    fn bind<'d, ID: Identity>(
        driver: &mut driver::Local<'d>,
        config: &config::Prepared<T>,
        bound: Option<T::BoundListener>,
        (): (),
    ) -> Result<(Self::Listener<'d, ID>, SocketAddr), creation::Error> {
        let mut options = T::options(config.stream);
        let (fd, addr) = match bound {
            Some(source) => T::adopt(driver, source),
            None => T::bind(
                driver,
                &config.bind,
                config.backlog,
                &config.transport,
                &mut options,
            ),
        }
        .map_err(creation::Error::Binding)?;
        Ok(((fd, options.prepare()), addr))
    }
}

impl Listen<Tcp> for Ordinary {
    fn bind<'d, ID: Identity>(
        _: &mut driver::Local<'d>,
        config: &config::Prepared<Tcp>,
        bound: Option<<Tcp as dope_net::Listen>::BoundListener>,
        range: Self::Reservation<'d, ID>,
    ) -> Result<(Self::Listener<'d, ID>, SocketAddr), creation::Error> {
        let options = Tcp::options(config.stream);
        let source = match bound {
            Some(bound) => socket::raw::Listener::from_bound(range, bound, options),
            None => socket::raw::Listener::bind(
                range,
                config.bind,
                config.backlog,
                &config.transport,
                options,
            ),
        }
        .map_err(creation::Error::OrdinaryListener)?;
        let addr = source.local_addr();
        Ok((source, addr))
    }
}
