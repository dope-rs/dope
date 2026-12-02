pub mod common;

use common::{
    driver::{support::Targets as _, tuning::Tuned},
    rt::{Runtime, finish},
    wake::Seen,
};
use dope_core::{
    Backend, Errno,
    dope_sys::io::socket::option as native_option,
    driver::{
        retained::flight,
        route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind},
    },
    executor::session,
    io::{
        fd::handles::Descriptor,
        socket::{install::Install, option, option::Tuning, pending},
    },
};
use dope_test::{
    reclaim::Reports,
    scope::{Driver, Run},
};
use o3::mem::slot;
use std::{cell::Cell, mem::MaybeUninit, net::UdpSocket, os::fd::AsFd as _, time::Duration};

#[test]
fn empty_tuning_preserves_nonempty_completion() {
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), Some(setting), None, None, None, None, None);
    let runtime = Runtime::quic::<2, 8>();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("flight fixture")
                .slots();
            let (socket, _) = Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                .expect("bound datagram socket");
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let empty = Tuning::try_new(
                &mut driver,
                &flights,
                owner,
                socket.into(),
                option::Set::EMPTY,
            );
            let socket = match empty {
                Ok(Tuning::Applied(socket)) => Some(socket),
                _ => None,
            }
            .expect("empty tuning applies synchronously");
            let tuning = Tuning::try_new(&mut driver, &flights, owner, socket, options)
                .map_err(|rejected| rejected.into_parts().1)
                .expect("empty tuning leaves the flight slot available");
            let socket = match tuning {
                Tuning::Applied(socket) => socket,
                Tuning::Pending(pending) => {
                    let mut place = MaybeUninit::uninit();
                    let mut pending = [Some(slot::raw::Vacant::new(&mut place).insert(pending))];
                    let mut done = [None];
                    let count = Cell::new(0);
                    let mut completion = session::Completion::new();
                    session
                        .with_app(
                            &mut completion,
                            Tuned {
                                pending: &mut pending,
                                targets: [target],
                                done: &mut done,
                                count: &count,
                            },
                            |mut app| {
                                app.drive_for(
                                    Duration::from_secs(1),
                                    Seen {
                                        count: &count,
                                        expected: 1,
                                        first: None,
                                    },
                                )
                                .expect("tuning completion");
                            },
                        )
                        .expect("tuning owner retirement");
                    let done = done[0].take().expect("typed tuning completion");
                    let pending = pending[0].take().expect("original tuning owner");
                    let (socket, outcome) = pending::Tuning::complete(pending, &done)
                        .ok()
                        .expect("matching tuning authority");
                    assert_eq!(outcome, Ok(()));
                    socket.into_inner()
                }
            };
            Descriptor::close(socket, session.scope().lifecycle());
        }),
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}

#[test]
fn settled_tuning_reuses_flight() {
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None);
    let runtime = Runtime::quic::<2, 8>()
        .queue_layout(dope_core::driver::settings::QueueLayout::fixed::<8, 8>());
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("flight fixture")
                .slots();
            let (socket, _) = Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                .expect("bound datagram socket");
            let mut socket = Descriptor::from(socket);
            let index = socket.index();
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            for iteration in 0..2 {
                let tuning =
                    Tuning::try_new(&mut session.driver(), &flights, owner, socket, options)
                        .map_err(|rejected| rejected.into_parts().1)
                        .expect("tuning reuses the sole flight slot");
                socket = match tuning {
                    Tuning::Applied(socket) => socket,
                    Tuning::Pending(mut pending) => {
                        if iteration == 0 {
                            pending
                                .try_cancel(&mut session.driver())
                                .expect("typed tuning cancellation");
                        }
                        let mut place = MaybeUninit::uninit();
                        let mut pending = [Some(slot::raw::Vacant::new(&mut place).insert(pending))];
                        let mut done = [None];
                        let count = Cell::new(0);
                        let mut completion = session::Completion::new();
                        session
                            .with_app(
                                &mut completion,
                                Tuned {
                                    pending: &mut pending,
                                    targets: [target],
                                    done: &mut done,
                                    count: &count,
                                },
                                |mut app| {
                                    app.drive_for(
                                        Duration::from_secs(1),
                                        Seen {
                                            count: &count,
                                            expected: 1,
                                            first: None,
                                        },
                                    )
                                    .expect("tuning completion");
                                },
                            )
                            .expect("tuning owner retirement");
                        let done = done[0].take().expect("typed tuning completion");
                        let pending = pending[0].take().expect("original tuning owner");
                        let mut pending = pending;
                        if iteration == 1 {
                            let driver = session.scope().lifecycle();
                            for _ in 0..8 {
                                let (idle, _) = Install::bind_udp(
                                    driver.context(),
                                    common::LOCALHOST,
                                    common::DATAGRAM,
                                )
                                .expect("idle socket");
                                Descriptor::close(Descriptor::from(idle), driver);
                            }
                            pending
                                .get_mut()
                                .try_cancel(driver.context())
                                .expect("settled tuning needs no SQ capacity");
                        }
                        let (socket, outcome) = pending::Tuning::complete(pending, &done)
                            .ok()
                            .expect("matching tuning authority");
                        if iteration == 0 {
                            assert!(outcome.is_ok() || outcome == Err(Errno::CANCELED));
                        } else {
                            assert_eq!(outcome, Ok(()));
                        }
                        socket.into_inner()
                    }
                };
                assert_eq!(socket.index(), index);
            }
            Descriptor::close(socket, session.scope().lifecycle());
        }),
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}

#[test]
fn failed_tuning_keeps_errno_and_reuses_descriptor() {
    let source = UdpSocket::bind(common::LOCALHOST).expect("source socket");
    let expected = <Backend as native_option::Source>::set(
        source.as_fd(),
        native_option::Kind::NoDelay,
        &native_option::Value::from_enabled(true),
    )
    .expect_err("TCP option on a UDP socket");
    let setting = option::Buffer::try_from(4096_usize).expect("valid buffer size");
    let options = option::Set::new(Some(setting), None, None, None, None, None, None);
    let invalid = option::Set::new(None, None, Some(option::Switch::On), None, None, None, None);
    let runtime = Runtime::quic::<2, 8>();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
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
                Install::adopt_udp(&mut *driver, source.into()).expect("adopt source socket");
            let socket = Descriptor::from(socket);
            let index = socket.index();
            let owner = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let failed = match Tuning::try_new(&mut driver, &flights, owner, socket, invalid) {
                Err(rejected) => {
                    let (socket, cause) = rejected.into_parts();
                    let error = match cause {
                        pending::Cause::Option(error) => Some(error),
                        _ => None,
                    }
                    .expect("invalid option preserves its native error");
                    Some((socket, error))
                }
                Ok(Tuning::Pending(pending)) => {
                    let mut place = MaybeUninit::uninit();
                    let mut pending = [Some(slot::raw::Vacant::new(&mut place).insert(pending))];
                    let mut done = [None];
                    let count = Cell::new(0);
                    let mut completion = session::Completion::new();
                    session
                        .with_app(
                            &mut completion,
                            Tuned {
                                pending: &mut pending,
                                targets: [target],
                                done: &mut done,
                                count: &count,
                            },
                            |mut app| {
                                app.drive_for(
                                    Duration::from_secs(1),
                                    Seen {
                                        count: &count,
                                        expected: 1,
                                        first: None,
                                    },
                                )
                                .expect("tuning completion");
                            },
                        )
                        .expect("tuning owner retirement");
                    let done = done[0].take().expect("typed tuning completion");
                    let pending = pending[0].take().expect("original tuning owner");
                    let (socket, outcome) = pending::Tuning::complete(pending, &done)
                        .ok()
                        .expect("matching failed tuning authority");
                    Some((
                        socket.into_inner(),
                        outcome.expect_err("TCP option on a UDP socket"),
                    ))
                }
                Ok(Tuning::Applied(_)) => None,
            };
            let (socket, error) = failed.expect("invalid option must fail");
            assert_eq!(error, expected);
            assert_eq!(socket.index(), index);
            let owner = session
                .driver()
                .driver_ref()
                .tuned_target::<KeyTag<2>>(SlotIndex::ZERO);
            let target = owner.operation::<kind::Tuning>();
            let tuning = Tuning::try_new(&mut session.driver(), &next, owner, socket, options)
                .map_err(|rejected| rejected.into_parts().1)
                .expect("failed tuning releases its transaction");
            let socket = match tuning {
                Tuning::Applied(socket) => socket,
                Tuning::Pending(pending) => {
                    let mut place = MaybeUninit::uninit();
                    let mut pending = [Some(slot::raw::Vacant::new(&mut place).insert(pending))];
                    let mut done = [None];
                    let count = Cell::new(0);
                    let mut completion = session::Completion::new();
                    session
                        .with_app(
                            &mut completion,
                            Tuned {
                                pending: &mut pending,
                                targets: [target],
                                done: &mut done,
                                count: &count,
                            },
                            |mut app| {
                                app.drive_for(
                                    Duration::from_secs(1),
                                    Seen {
                                        count: &count,
                                        expected: 1,
                                        first: None,
                                    },
                                )
                                .expect("tuning completion");
                            },
                        )
                        .expect("tuning owner retirement");
                    let done = done[0].take().expect("typed tuning completion");
                    let pending = pending[0].take().expect("original tuning owner");
                    let (socket, outcome) = pending::Tuning::complete(pending, &done)
                        .ok()
                        .expect("matching next-route authority");
                    assert_eq!(outcome, Ok(()));
                    socket.into_inner()
                }
            };
            assert_eq!(socket.index(), index);
            Descriptor::close(socket, session.scope().lifecycle());
        }),
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclamation: {reports:?}"
    );
}
