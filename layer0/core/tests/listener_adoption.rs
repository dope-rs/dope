use std::net::TcpStream;

use dope_core::{
    driver::{route, settings},
    io::socket::{Listener, install::Install},
};
use dope_test::harness::Executor;

use crate::common::rt::profile;

pub mod common;

#[test]
fn adopts_known_listener() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener");
    let local = listener.local_addr();
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit::<route::Route, 0>(config, [], |core| {
        let driver = core.split().1;
        let (listener, address) =
            Install::adopt_bound(driver.context(), listener).expect("install listener");
        assert_eq!(address, local);
        let _peer = TcpStream::connect(address).expect("installed listener");
        driver.release(listener);
    });
}
