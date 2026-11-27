use std::net::SocketAddr;

use dope_core::{driver, driver::route::KeyTag};
use dope_manifold::{
    app::creation,
    network::datagram::plan::{Config, Plan},
};
use dope_test::harness::signals::Gate;

use super::handler::{Handler, State};

pub struct Idle(pub Gate);

impl Idle {
    pub fn bind<'d>(
        self,
        addr: SocketAddr,
        driver: &mut driver::Local<'d>,
    ) -> Result<Handler<'d, 'd>, creation::Error> {
        let config = Config::new(1, 0, 1).map_err(creation::Error::Config)?;
        Handler::bind(
            Plan::<KeyTag<0>>::new(config).prepare(driver)?,
            addr,
            State::Idle(self),
            driver,
        )
    }
}
