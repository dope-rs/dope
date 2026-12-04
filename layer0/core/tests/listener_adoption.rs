use dope_core::executor::Build as _;
use std::{
    io::Read as _,
    net::{TcpListener, TcpStream, UdpSocket},
    os::{fd::AsFd as _, unix::net::UnixStream},
    time::Duration,
};

use dope_core::{
    Backend, Errno,
    dope_sys::io::socket::Socket as _,
    driver::{route, settings},
    io::socket::{self, Listener, install, install::Install},
};
use dope_test::reclaim::Reports;

use crate::common::rt::profile;

pub mod common;

#[test]
fn adopts_known_listener() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener");
    let local = listener.local_addr();
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new::<route::Route>(config, []);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.split().1;
            let (listener, address) =
                Install::adopt_bound(driver.context(), listener).expect("install listener");
            assert_eq!(address, local);
            let _peer = TcpStream::connect(address).expect("installed listener");
            driver.release(listener);
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn connected_admission() {
    let listener = TcpListener::bind(common::LOCALHOST).expect("listener");
    let address = listener.local_addr().expect("listener address");
    let stream = TcpStream::connect(address).expect("connected stream");
    let (mut peer, source) = listener.accept().expect("peer");
    stream.set_nonblocking(true).expect("nonblocking input");
    let control = stream.try_clone().expect("control descriptor");
    peer.set_read_timeout(Some(Duration::from_secs(5)))
        .expect("bounded close observation");
    {
        let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
            .with_files(settings::FileSlots::fixed::<0, 1>());
        let mut reports = Reports::new::<route::Route>(config, []);
        ().run(
            config,
            (),
            (),
            &mut reports,
            |_, _, core| {
                let driver = core.driver();
                let datagram = UdpSocket::bind(common::LOCALHOST).expect("wrong kind");
                assert!(matches!(
                    Install::adopt_peer(&mut *driver, datagram.into()),
                    Err(install::Error::Adopt(install::adopt::Error::StreamKind { actual }))
                        if actual == libc::SOCK_DGRAM
                ));
                assert!(matches!(
                    Install::adopt_peer(&mut *driver, listener.into()),
                    Err(install::Error::System { operation: install::Operation::Validate, fault })
                        if fault.is_not_conn()
                ));
                let (unix, _other) = UnixStream::pair().expect("non-Internet stream");
                assert!(matches!(
                    Install::adopt_peer(&mut *driver, unix.into()),
                    Err(install::Error::Address(socket::Error::Unsupported { family, .. }))
                        if family == libc::AF_UNIX
                ));
                let socket =
                    Install::adopt_peer(&mut *driver, stream.into()).expect("returned slot");
                assert_eq!(control.local_addr().expect("preserved source"), source);
                assert_eq!(control.peer_addr().expect("preserved peer"), address);
                assert!(matches!(
                    Backend::recv_now::<Errno>(control.as_fd(), &mut [0]),
                    Err(error) if error.is_block()
                ));
                let datagram = UdpSocket::bind(common::LOCALHOST).expect("full input");
                assert!(matches!(
                    Install::adopt_peer(&mut *driver, datagram.into()),
                    Err(install::Error::Slot(install::slot::Error::Capacity {
                        available: 0
                    }))
                ));
                drop(control);
                assert!(matches!(
                    Backend::recv_now::<Errno>(peer.as_fd(), &mut [0]),
                    Err(error) if error.is_block()
                ));
                core.split().1.release(socket);
            },
            |native| native.expect("native retirement"),
        );
        assert!(
            reports.events().expect("valid reclamation").is_empty(),
            "unexpected reclamation: {reports:?}"
        );
    };
    assert_eq!(peer.read(&mut [0]).expect("retired connection"), 0);
}
