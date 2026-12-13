use dope_core::dope_sys::io::reactor::event::kind;
use dope_core::driver::settings::Config;

use crate::common::driver::Native as _;
use crate::common::driver::tuning::{self, Tuned};
use dope_core::{
    Backend, Errno,
    dope_sys::io::socket::option::{Kind, Source, Value},
    driver::{
        route::{KeyTag, indices::SlotIndex},
        settings::QueueLayout,
    },
    io::{
        fd::handles::Descriptor,
        socket::{
            install::Install,
            option::{self, Tuning},
            pending,
        },
    },
};
use dope_test::harness::Executor;
use dope_test::setup::{profile, support::Targets as _};
use std::{mem::MaybeUninit, net::UdpSocket, os::fd::AsFd as _};

#[test]
fn empty_preserves_flight() {
    let direct = UdpSocket::bind(crate::common::LOCALHOST).expect("local socket");
    let mut observed = None;
    let [recv, send] =
        [(Kind::RECV_BUFFER, 4096_u16), (Kind::SEND_BUFFER, 8192)].map(|(kind, n)| {
            Backend::set(direct.as_fd(), kind, &Value::new(i32::from(n))).expect("native option");
            option::Buffer::try_from(usize::from(n)).expect("valid buffer size")
        });
    let options = option::Set::new(Some(recv), Some(send), None, None, None, None, None).prepare();
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit(
        config,
        [crate::common::FRAMEWORK],
        |core, group: &mut crate::common::Udp, _| {
            let (socket, lease) = group.try_bind().expect("UDP group");
            observed = Some(socket);
            let driver = core.driver();
            let flights = driver.try_slots::<KeyTag<1>, 1>().expect("flight fixture");
            let (socket, _) = Install::adopt_routed(driver, lease).expect("adopt socket");
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let empty = flights.tune(driver, owner, socket.into(), None);
            let socket = match empty {
                Ok(Tuning::Applied(socket)) => Some(socket),
                _ => None,
            }
            .expect("empty tuning applies synchronously");
            let tuning = flights
                .tune(driver, owner, socket, options.as_ref())
                .map_err(|rejected| rejected.into_parts().1)
                .expect("empty tuning leaves the flight slot available");
            let (socket, outcome) =
                Tuned::try_settle(core, target, tuning, &mut MaybeUninit::uninit())
                    .expect("matching tuning completion");
            assert_eq!(outcome, Ok(()));
            core.split().1.release(socket);
        },
    );
    let [expected, actual] = [direct, observed.expect("option observer")].map(|socket| {
        [
            Backend::get_option::<{ libc::SO_RCVBUF }, Errno>(socket.as_fd()).expect("receive"),
            Backend::get_option::<{ libc::SO_SNDBUF }, Errno>(socket.as_fd()).expect("send"),
        ]
    });
    assert_eq!(actual, expected);
}

#[test]
fn settled_reuses_flight() {
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None).prepare();
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_queues(QueueLayout::fixed::<8, 8>());
    Executor::audit(config, [crate::common::FRAMEWORK], |core, _: &mut (), _| {
        let driver = core.driver();
        let flights = driver.try_slots::<KeyTag<1>, 1>().expect("flight fixture");
        let (socket, _) =
            Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM)
                .expect("bound datagram socket");
        let mut socket = Descriptor::from(socket);
        let index = socket.slot();
        let owner = driver
            .driver_ref()
            .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
        let target = owner.operation::<kind::Tuning>();
        for round in 0..2 {
            let tuning = flights
                .tune(core.driver(), owner, socket, options.as_ref())
                .map_err(|rejected| rejected.into_parts().1)
                .expect("tuning reuses the sole flight slot");
            socket = match tuning {
                Tuning::Applied(socket) => socket,
                Tuning::Pending(pending) => {
                    if round == 0 {
                        pending
                            .try_cancel(core.driver())
                            .expect("typed tuning cancellation");
                    }
                    let (pending, [done]) =
                        tuning::try_wait(core, [Some(target)], pending, &mut MaybeUninit::uninit())
                            .expect("tuning completion and owner retirement");
                    if round == 1 {
                        let driver = core.split().1;
                        for _ in 0..8 {
                            let (idle, _) = Install::bind_udp(
                                driver.context(),
                                crate::common::LOCALHOST,
                                crate::common::DATAGRAM,
                            )
                            .expect("idle socket");
                            driver.release(Descriptor::from(idle));
                        }
                        pending
                            .try_cancel(driver.context())
                            .expect("settled tuning needs no SQ capacity");
                    }
                    let (socket, outcome) =
                        tuning::try_complete(pending, done).expect("matching tuning authority");
                    if round == 0 {
                        assert!(outcome.is_ok() || outcome == Err(Errno::CANCELED));
                    } else {
                        assert_eq!(outcome, Ok(()));
                    }
                    socket
                }
            };
            assert_eq!(socket.slot(), index);
        }
        core.split().1.release(socket);
    });
}

#[test]
fn failure_reuses_slot() {
    let source = UdpSocket::bind(crate::common::LOCALHOST).expect("source socket");
    let expected =
        <Backend as Source>::set(source.as_fd(), Kind::NO_DELAY, &Value::from_enabled(true));
    assert!(expected.is_err(), "TCP option on a UDP socket");
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None).prepare();
    let invalid =
        option::Set::new(None, None, Some(option::Switch::On), None, None, None, None).prepare();
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit(config, [crate::common::FRAMEWORK], |core, _: &mut (), _| {
        let driver = core.driver();
        let flights = driver.try_slots::<KeyTag<1>, 1>().expect("flight fixture");
        let next = driver
            .try_slots::<KeyTag<2>, 1>()
            .expect("next route flight");
        let (socket, _) =
            Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM)
                .expect("source socket");
        let socket = Descriptor::from(socket);
        let index = socket.slot();
        let owner = driver
            .driver_ref()
            .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
        let target = owner.operation::<kind::Tuning>();
        let mut fault = MaybeUninit::uninit();
        let (socket, outcome) = match flights.tune(driver, owner, socket, invalid.as_ref()) {
            Err(rejected) => {
                let (socket, cause) = rejected.into_parts();
                let error = match cause {
                    pending::Cause::Option(error) => Some(error),
                    _ => None,
                }
                .expect("invalid option preserves its native error");
                (socket, Err(error))
            }
            Ok(tuning) => Tuned::try_settle(core, target, tuning, &mut fault)
                .expect("matching failed tuning completion"),
        };
        assert_eq!(outcome, expected);
        assert_eq!(socket.slot(), index);
        let owner = core
            .driver()
            .driver_ref()
            .tuned_target::<KeyTag<2>>(SlotIndex::ZERO);
        let target = owner.operation::<kind::Tuning>();
        let tuning = next
            .tune(core.driver(), owner, socket, options.as_ref())
            .map_err(|rejected| rejected.into_parts().1)
            .expect("failed tuning releases its transaction");
        let (socket, outcome) = Tuned::try_settle(core, target, tuning, &mut fault)
            .expect("matching next-route completion");
        assert_eq!(outcome, Ok(()));
        assert_eq!(socket.slot(), index);
        core.split().1.release(socket);
    });
}
