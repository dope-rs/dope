use std::{net::TcpStream, os::unix::net::UnixStream, path::Path};

use dope_core::{
    driver::{route, settings},
    io::socket::{Listener, Unix, install::Install},
};
use dope_test::harness::{Executor, support::file::Directory};

use crate::common::rt::profile;

pub mod common;

#[test]
fn adopts_known_listener() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener");
    let local = listener.local_addr();
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit::<route::Route, 0, ()>(config, [], |core, _, _| {
        let driver = core.split().1;
        let (listener, address) =
            Install::adopt_bound(driver.context(), listener).expect("install listener");
        assert_eq!(address, local);
        let _peer = TcpStream::connect(address).expect("installed listener");
        driver.release(listener);
    });
}

#[test]
fn adopts_unix_listener() {
    let root = Directory::try_with(Path::new(env!("CARGO_TARGET_TMPDIR")), "adopt", |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("socket directory");
    let path = root.path().join("listen");
    let bound = Unix::from_path(&path).expect("Unix address");
    let listener = bound.listen().expect("listener");
    assert!(listener.local_addr() == bound);
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit::<route::Route, 0, ()>(config, [], |core, _, _| {
        let driver = core.split().1;
        let (listener, address) =
            Install::adopt_bound(driver.context(), listener).expect("install listener");
        assert!(address == bound);
        let _peer = UnixStream::connect(&path).expect("installed listener");
        driver.release(listener);
    });
    assert!(path.exists());
}
