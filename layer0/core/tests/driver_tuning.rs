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
use std::{
    array,
    mem::MaybeUninit,
    net::UdpSocket,
    os::fd::{AsFd as _, AsRawFd as _},
};

#[test]
fn empty_preserves_flight() {
    let [source, direct] =
        array::from_fn(|_| UdpSocket::bind(common::LOCALHOST).expect("local socket"));
    let observed = source.try_clone().expect("option observer");
    let [recv, send] = [(Kind::RecvBuffer, 4096_u16), (Kind::SendBuffer, 8192)].map(|(kind, n)| {
        Backend::set(direct.as_fd(), kind, &Value::new(i32::from(n))).expect("native option");
        option::Buffer::try_from(usize::from(n)).expect("valid buffer size")
    });
    let options = option::Set::new(Some(recv), Some(send), None, None, None, None, None).prepare();
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("flight fixture")
                .slots();
            let (socket, _) = Install::adopt_udp(driver, source.into()).expect("adopt socket");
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
        })
        .expect("native retirement");
    let [expected, actual] = [direct, observed].map(|socket| {
        [libc::SO_RCVBUF, libc::SO_SNDBUF].map(|option| {
            let mut value: libc::c_int = 0;
            let mut length = size_of::<libc::c_int>() as libc::socklen_t;
            // SAFETY: each buffer option writes one integer into the supplied live storage.
            let status = unsafe {
                libc::getsockopt(
                    socket.as_raw_fd(),
                    libc::SOL_SOCKET,
                    option,
                    (&raw mut value).cast(),
                    &raw mut length,
                )
            };
            assert_eq!(status, 0);
            value
        })
    });
    assert_eq!(actual, expected);
    reports.assert_empty();
}

#[test]
fn settled_reuses_flight() {
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None).prepare();
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_queues(QueueLayout::fixed::<8, 8>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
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
                let tuning = flights
                    .tune(core.driver(), owner, socket, options.as_ref())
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
                        let pending = slot::Vacant::new(&mut place).insert(pending);
                        let (mut pending, [done]) = tuning::try_wait(
                            core,
                            [Some(target)],
                            pending,
                            &mut MaybeUninit::uninit(),
                        )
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
        })
        .expect("native retirement");
    reports.assert_empty();
}

#[test]
fn failure_reuses_slot() {
    let source = UdpSocket::bind(common::LOCALHOST).expect("source socket");
    let expected =
        <Backend as Source>::set(source.as_fd(), Kind::NoDelay, &Value::from_enabled(true));
    assert!(expected.is_err(), "TCP option on a UDP socket");
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None).prepare();
    let invalid =
        option::Set::new(None, None, Some(option::Switch::On), None, None, None, None).prepare();
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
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
            assert_eq!(socket.index(), index);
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
            assert_eq!(socket.index(), index);
            core.split().1.release(socket);
        })
        .expect("native retirement");
    reports.assert_empty();
}
