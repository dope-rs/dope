use crate::{
    app::creation,
    network::{
        conn::setup,
        listener::{config, runtime::accept},
    },
};
use dope_core::driver::{self, route::Identity};

type Local<T> = <<T as dope_net::Transport>::Prepared as socket::Prepared>::Local;

pub struct Fixed;
pub struct Ordinary;
pub trait Policy: accept::raw::Source {
    const ORDINARY: bool;
    type Connection<'d>: setup::Native<'d>;
}
pub trait Listen<T: dope_net::Listen<Prepared: quota::Family>>: Policy {
    fn bind<'d, ID: Identity>(
        driver: &mut driver::Local<'d>,
        config: &config::Prepared<T>,
        bound: Option<T::BoundListener>,
        permit: Self::Reservation<'d, ID>,
    ) -> Result<(Self::Listener<'d, ID>, Local<T>), creation::Error>;
}

use crate::{app::env::quota, network::Setup};
use dope_core::io::socket;
impl Policy for Fixed {
    const ORDINARY: bool = false;
    type Connection<'d> = Setup<'d>;
}
impl Policy for Ordinary {
    const ORDINARY: bool = true;
    type Connection<'d> = setup::Owned<'d>;
}
impl<T: dope_net::Listen<Prepared: quota::Family>> Listen<T> for Fixed {
    fn bind<'d, ID: Identity>(
        driver: &mut driver::Local<'d>,
        config: &config::Prepared<T>,
        bound: Option<T::BoundListener>,
        (): (),
    ) -> Result<(Self::Listener<'d, ID>, Local<T>), creation::Error> {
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

impl<T> Listen<T> for Ordinary
where
    T: dope_net::Listen<
            Prepared: quota::Family + socket::Bind<T::ListenerConfig>,
            BoundListener = socket::Listener<<T as dope_net::Transport>::Prepared>,
        >,
{
    fn bind<'d, ID: Identity>(
        _: &mut driver::Local<'d>,
        config: &config::Prepared<T>,
        bound: Option<T::BoundListener>,
        range: Self::Reservation<'d, ID>,
    ) -> Result<(Self::Listener<'d, ID>, Local<T>), creation::Error> {
        let options = T::options(config.stream);
        match bound {
            Some(bound) => socket::raw::Listener::from_bound(range, bound, options),
            None => socket::raw::Listener::bind(
                range,
                &T::Prepared::from(&config.bind),
                config.backlog,
                &config.transport,
                options,
            ),
        }
        .map_err(creation::Error::OrdinaryListener)
    }
}
