use dope_core::dope_sys::io::reactor::event::kind;
use dope_core::driver::settings::Config;
pub mod common;

use common::{
    driver::{
        support::Targets as _,
        tuning::{self, Tuned},
    },
    rt::profile,
};
use dope_core::{
    Backend, Errno,
    dope_sys::io::socket::option::{Kind, Source, Value},
    driver::{
        retained::flight,
        route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind::Any},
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
use dope_test::reclaim::Reports;
use o3::mem::slot;
use std::{mem::MaybeUninit, net::UdpSocket, os::fd::AsFd as _};

#[test]
fn empty_preserves_flight() {
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), Some(setting), None, None, None, None, None);
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config).run(
        &mut reports,
        |core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("flight fixture")
                .slots();
            let (socket, _) = Install::bind_udp(driver, common::LOCALHOST, common::DATAGRAM)
                .expect("bound datagram socket");
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let empty = Tuning::try_new(driver, &flights, owner, socket.into(), option::Set::EMPTY);
            let socket = match empty {
                Ok(Tuning::Applied(socket)) => Some(socket),
                _ => None,
            }
            .expect("empty tuning applies synchronously");
            let tuning = Tuning::try_new(driver, &flights, owner, socket, options)
                .map_err(|rejected| rejected.into_parts().1)
                .expect("empty tuning leaves the flight slot available");
            let (socket, outcome) =
                Tuned::try_settle(core, target, tuning).expect("matching tuning completion");
            assert_eq!(outcome, Ok(()));
            core.split().1.release(socket);
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}

#[test]
fn settled_reuses_flight() {
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None);
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_queues(QueueLayout::fixed::<8, 8>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config).run(
        &mut reports,
        |core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("flight fixture")
                .slots();
            let (socket, _) = Install::bind_udp(driver, common::LOCALHOST, common::DATAGRAM)
                .expect("bound datagram socket");
            let mut socket = Descriptor::from(socket);
            let index = socket.index();
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            for round in 0..2 {
                let tuning = Tuning::try_new(core.driver(), &flights, owner, socket, options)
                    .map_err(|rejected| rejected.into_parts().1)
                    .expect("tuning reuses the sole flight slot");
                socket = match tuning {
                    Tuning::Applied(socket) => socket,
                    Tuning::Pending(mut pending) => {
                        if round == 0 {
                            pending
                                .try_cancel(core.driver())
                                .expect("typed tuning cancellation");
                        }
                        let mut place = MaybeUninit::uninit();
                        let mut pending = slot::raw::Vacant::new(&mut place).insert(pending);
                        let [done] = tuning::try_wait(core, [Some(target)])
                            .expect("tuning completion and owner retirement");
                        if round == 1 {
                            let driver = core.split().1;
                            for _ in 0..8 {
                                let (idle, _) = Install::bind_udp(
                                    driver.context(),
                                    common::LOCALHOST,
                                    common::DATAGRAM,
                                )
                                .expect("idle socket");
                                driver.release(Descriptor::from(idle));
                            }
                            pending
                                .get_mut()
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
                        socket.into_inner()
                    }
                };
                assert_eq!(socket.index(), index);
            }
            core.split().1.release(socket);
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}

#[test]
fn failure_reuses_slot() {
    let source = UdpSocket::bind(common::LOCALHOST).expect("source socket");
    let expected =
        <Backend as Source>::set(source.as_fd(), Kind::NoDelay, &Value::from_enabled(true))
            .err()
            .expect("TCP option on a UDP socket");
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None);
    let invalid = option::Set::new(None, None, Some(option::Switch::On), None, None, None, None);
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config).run(
        &mut reports,
        |core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("flight fixture")
                .slots();
            let next = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<2>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("next route flight")
                .slots();
            let (socket, _) =
                Install::adopt_udp(driver, source.into()).expect("adopt source socket");
            let socket = Descriptor::from(socket);
            let index = socket.index();
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let (socket, error) = match Tuning::try_new(driver, &flights, owner, socket, invalid) {
                Err(rejected) => {
                    let (socket, cause) = rejected.into_parts();
                    let error = match cause {
                        pending::Cause::Option(error) => Some(error),
                        _ => None,
                    }
                    .expect("invalid option preserves its native error");
                    (socket, error)
                }
                Ok(tuning) => {
                    let (socket, outcome) = Tuned::try_settle(core, target, tuning)
                        .expect("matching failed tuning completion");
                    (socket, outcome.err().expect("TCP option on a UDP socket"))
                }
            };
            assert_eq!(error, expected);
            assert_eq!(socket.index(), index);
            let owner = core
                .driver()
                .driver_ref()
                .tuned_target::<KeyTag<2>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let tuning = Tuning::try_new(core.driver(), &next, owner, socket, options)
                .map_err(|rejected| rejected.into_parts().1)
                .expect("failed tuning releases its transaction");
            let (socket, outcome) =
                Tuned::try_settle(core, target, tuning).expect("matching next-route completion");
            assert_eq!(outcome, Ok(()));
            assert_eq!(socket.index(), index);
            core.split().1.release(socket);
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}
