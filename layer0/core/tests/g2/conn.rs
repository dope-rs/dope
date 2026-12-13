use dope_core::driver::settings::Config;

use crate::common::driver::Native as _;
use crate::common::driver::tuning::Connected;
use dope_core::{
    Backend, Errno,
    dope_sys::io::{
        reactor::event::Connect,
        socket::option::{Kind, Source as _, Value},
    },
    driver::route::{KeyTag, indices::SlotIndex},
    io::{
        fd::handles::Descriptor,
        socket::{Inet, install::Install, option},
    },
};
use dope_test::setup::{profile, support::Targets as _};
use dope_test::{harness::Executor, reclaim::Reports};
use std::{mem::MaybeUninit, net::UdpSocket, os::fd::AsFd as _, time::Duration};

#[test]
fn completed_connect_cancel() {
    let source = UdpSocket::bind(crate::common::LOCALHOST).expect("source");
    let dest = UdpSocket::bind(crate::common::LOCALHOST).expect("dest");
    let peer = dest.local_addr().expect("dest address");
    let address = Inet::from(&peer);
    let buffer = option::Buffer::try_from(4096_usize).expect("buffer size");
    let options = option::Set::new(Some(buffer), Some(buffer), None, None, None, None, None);
    let period = option::Period::try_from(Duration::from_secs(1)).expect("period");
    let invalid = option::Set::new(
        None,
        Some(buffer),
        None,
        None,
        Some(period),
        Some(period),
        None,
    );
    let error = Backend::set(source.as_fd(), Kind::KEEP_ALIVE_IDLE, &Value::new(1))
        .err()
        .expect("TCP idle on UDP");
    Backend::set(dest.as_fd(), Kind::SEND_BUFFER, &Value::new(4096)).expect("reference buffer");
    let sndbuf = |socket: &UdpSocket| {
        Backend::get_option::<{ libc::SO_SNDBUF }, Errno>(socket.as_fd()).expect("send buffer")
    };
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new(config, [crate::common::FRAMEWORK]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let flights = driver.try_slots::<KeyTag<1>, 1>().expect("connect flight");
            let (socket, _) = Install::adopt_udp(
                driver,
                source.try_clone().expect("observable source").into(),
            )
            .expect("source descriptor");
            let target = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let mut current = Descriptor::from(socket);
            for (options, expected) in [(&invalid, Err(Connect::Option(error))), (&options, Ok(()))]
            {
                let (pending, done) = Connected::try_connect(
                    core,
                    &flights,
                    target,
                    current,
                    options,
                    &address,
                    &mut MaybeUninit::uninit(),
                )
                .expect("connect completion");
                pending
                    .try_cancel(core.driver())
                    .expect("completed cancellation");
                let (socket, outcome) = pending.complete(&done).ok().expect("matching connect");
                assert_eq!(outcome, expected);
                current = socket;
                if expected.is_err() {
                    assert_eq!(sndbuf(&source), sndbuf(&dest));
                    assert_eq!(
                        source
                            .peer_addr()
                            .err()
                            .expect("unconnected")
                            .raw_os_error(),
                        Some(libc::ENOTCONN)
                    );
                }
            }
            assert_eq!(source.peer_addr().expect("connected source"), peer);
            core.split().1.release(current);
        })
        .expect("native retirement");
    reports.assert_empty();
}

#[test]
fn matches_native_flight() {
    let sources = [
        UdpSocket::bind(crate::common::LOCALHOST).expect("first source"),
        UdpSocket::bind(crate::common::LOCALHOST).expect("second source"),
    ];
    let dest = UdpSocket::bind(crate::common::LOCALHOST).expect("dest");
    let address = Inet::from(&dest.local_addr().expect("dest address"));
    let options = option::Set::default();
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new(config, [crate::common::FRAMEWORK]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let flights = driver.try_slots::<KeyTag<1>, 2>().expect("connect flights");
            let target = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let [(first, first_rx), (second, next_rx)] = sources.map(|source| {
                let (socket, _) =
                    Install::adopt_udp(core.driver(), source.into()).expect("source descriptor");
                Connected::try_connect(
                    core,
                    &flights,
                    target,
                    socket.into(),
                    &options,
                    &address,
                    &mut MaybeUninit::uninit(),
                )
                .expect("connect completion")
            });
            let mismatch = second.complete(&first_rx);
            let rejected = mismatch.is_err();
            let (first, second) = match mismatch {
                Err(second) => (
                    first.complete(&first_rx).ok().expect("first connect"),
                    second.complete(&next_rx).ok().expect("second connect"),
                ),
                Ok(second) => (
                    first.complete(&next_rx).ok().expect("crossed connect"),
                    second,
                ),
            };
            assert!(
                first.1.is_ok() && second.1.is_ok(),
                "both connects complete successfully"
            );
            core.split().1.release(first.0);
            core.split().1.release(second.0);
            assert!(
                rejected,
                "same-target completion from another native flight was accepted"
            );
        })
        .expect("native retirement");
    reports.assert_empty();
}
