use crate::{
    app::creation,
    network::{Owned, Setup, conn::setup, listener::runtime::accept},
};
use dope_core::{
    driver::{self, route::Identity},
    io::socket,
};

type Local<T> = <<T as dope_net::Transport>::Prepared as socket::Prepared>::Local;

pub struct Fixed;
pub struct Ordinary;
pub trait Policy: accept::Source {
    const ORDINARY: bool;
    type Connection<'d>: setup::Native<'d>;
}

pub enum Source<T: dope_net::Listen> {
    Bind(T::Addr, socket::Backlog, T::ListenerConfig),
    Adopt(T::BoundListener),
}

pub trait Listen<T: dope_net::Listen>: Policy {
    fn bind<'d, ID: Identity>(
        driver: &mut driver::Local<'d>,
        source: Source<T>,
        stream: T::StreamConfig,
        permit: Self::Reservation<'d, ID>,
    ) -> Result<(Self::Listener<'d, ID>, Local<T>), creation::Error>;
}

impl Policy for Fixed {
    const ORDINARY: bool = false;
    type Connection<'d> = Setup<'d>;
}
impl Policy for Ordinary {
    const ORDINARY: bool = true;
    type Connection<'d> = Owned<'d>;
}
impl<T: dope_net::Listen> Listen<T> for Fixed {
    fn bind<'d, ID: Identity>(
        driver: &mut driver::Local<'d>,
        source: Source<T>,
        stream: T::StreamConfig,
        (): (),
    ) -> Result<(Self::Listener<'d, ID>, Local<T>), creation::Error> {
        let mut options = T::options(stream);
        let (fd, addr) = match source {
            Source::Adopt(bound) => T::adopt(driver, bound),
            Source::Bind(addr, backlog, policy) => {
                T::bind(driver, &addr, backlog, &policy, &mut options)
            }
        }
        .map_err(creation::Error::Binding)?;
        Ok(((fd, options.prepare()), addr))
    }
}

impl<T> Listen<T> for Ordinary
where
    T: dope_net::Listen<
            Prepared: socket::Bind<T::ListenerConfig>,
            BoundListener = socket::Listener<<T as dope_net::Transport>::Prepared>,
        >,
{
    fn bind<'d, ID: Identity>(
        _: &mut driver::Local<'d>,
        source: Source<T>,
        stream: T::StreamConfig,
        range: Self::Reservation<'d, ID>,
    ) -> Result<(Self::Listener<'d, ID>, Local<T>), creation::Error> {
        let options = T::options(stream);
        match source {
            Source::Adopt(bound) => socket::raw::Listener::from_bound(range, bound, options),
            Source::Bind(addr, backlog, policy) => socket::raw::Listener::bind(
                range,
                &T::Prepared::from(&addr),
                backlog,
                &policy,
                options,
            ),
        }
        .map_err(creation::Error::OrdinaryListener)
    }
}
