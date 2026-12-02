pub mod common;

use common::{
    driver::{support::Targets as _, tuning::Connected},
    rt::{Runtime, finish},
    wake::Seen,
};
use dope_core::{
    driver::{
        retained::{flight, raw},
        route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind},
    },
    executor::session,
    io::{
        fd::handles::Descriptor,
        socket::{Inet, install::Install, option, pending::Connection},
    },
};
use dope_test::{
    reclaim::Reports,
    scope::{Driver, Run},
};
use o3::mem::slot;
use std::{cell::Cell, mem::MaybeUninit, net::UdpSocket, time::Duration};

#[test]
fn completed_connect_cancel() {
    let source = UdpSocket::bind(common::LOCALHOST).expect("source");
    let dest = UdpSocket::bind(common::LOCALHOST).expect("dest");
    let peer = dest.local_addr().expect("dest address");
    let address = Inet::from(&peer);
    let buffer = option::Buffer::try_from(4096_usize).expect("buffer size");
    let options = option::Set::new(Some(buffer), Some(buffer), None, None, None, None, None);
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
                .expect("connect flight")
                .slots();
            let (socket, _) = Install::adopt_udp(
                &mut *driver,
                source.try_clone().expect("observable source").into(),
            )
            .expect("source descriptor");
            let target = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let mut place = MaybeUninit::<Connection>::uninit();
            // SAFETY: this is the full, correctly aligned repr(C) Connection backing;
            // only its Descriptor prefix is initialized before the flight is installed.
            let prefix = unsafe { &mut *place.as_mut_ptr().cast::<MaybeUninit<Descriptor>>() };
            let fd = slot::raw::Vacant::new(prefix).insert(Descriptor::from(socket));
            // SAFETY: the exact descriptor and fixed address outlive native completion.
            let flight =
                unsafe { raw::connect(&mut driver, &flights, target, &fd, &options, &address) }
                    .expect("connect submission");
            // SAFETY: the same full backing owns the matching descriptor and flight.
            let pending = unsafe { Connection::install(fd, flight) };
            let mut pending = [Some(pending)];
            let mut done = [None];
            let count = Cell::new(0);
            let mut completion = session::Completion::new();
            session
                .with_app(
                    &mut completion,
                    Connected {
                        pending: &mut pending,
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
                        .expect("connect completion");
                    },
                )
                .expect("connect owner retirement");
            let mut pending = pending[0].take().expect("original connection owner");
            pending
                .get_mut()
                .try_cancel(&mut session.driver())
                .expect("completed cancellation");
            let done = done[0].take().expect("typed connection completion");
            let (socket, outcome) = Connection::complete(pending, &done)
                .ok()
                .expect("matching connect");
            assert_eq!(outcome, Ok(()));
            assert_eq!(source.peer_addr().expect("connected source"), peer);
            Descriptor::close(socket, session.scope().lifecycle());
        }),
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn connect_completion_matches_native_flight() {
    let sources = [
        UdpSocket::bind(common::LOCALHOST).expect("first source"),
        UdpSocket::bind(common::LOCALHOST).expect("second source"),
    ];
    let dest = UdpSocket::bind(common::LOCALHOST).expect("dest");
    let address = Inet::from(&dest.local_addr().expect("dest address"));
    let options = option::Set::default();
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
                    flight::Capacity::fixed::<2>(),
                ))
                .expect("connect flights")
                .slots();
            let target = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let mut places = [MaybeUninit::<Connection>::uninit(), MaybeUninit::uninit()];
            let mut pending = [None, None];
            let mut done = [None, None];
            let count = Cell::new(0);
            for (index, (source, place)) in sources.into_iter().zip(&mut places).enumerate() {
                let mut driver = session.driver();
                let (socket, _) =
                    Install::adopt_udp(&mut *driver, source.into()).expect("source descriptor");
                // SAFETY: each place is the full, aligned Connection storage and only
                // its repr(C) descriptor prefix is initialized before installation.
                let prefix = unsafe { &mut *place.as_mut_ptr().cast::<MaybeUninit<Descriptor>>() };
                let fd = slot::raw::Vacant::new(prefix).insert(Descriptor::from(socket));
                // SAFETY: the fixed address and original descriptor outlive both completions.
                let flight =
                    unsafe { raw::connect(&mut driver, &flights, target, &fd, &options, &address) }
                        .expect("connect submission");
                // SAFETY: the supplied flight belongs to this exact initialized prefix.
                pending[index] = Some(unsafe { Connection::install(fd, flight) });
                let mut completion = session::Completion::new();
                session
                    .with_app(
                        &mut completion,
                        Connected {
                            pending: &mut pending,
                            done: &mut done,
                            count: &count,
                        },
                        |mut app| {
                            app.drive_for(
                                Duration::from_secs(1),
                                Seen {
                                    count: &count,
                                    expected: index + 1,
                                    first: None,
                                },
                            )
                            .expect("connect completion");
                        },
                    )
                    .expect("connect owner retirement");
            }
            let [first, second] = pending.map(|owner| owner.expect("original connection owner"));
            let [first_done, second_done] =
                done.map(|done| done.expect("typed connection completion"));
            // Both native operations are terminal before the mismatch is consumed.
            let mismatch = Connection::complete(second, &first_done);
            let rejected = mismatch.is_err();
            let (first, second) = match mismatch {
                Err(second) => (
                    Connection::complete(first, &first_done)
                        .ok()
                        .expect("first connect"),
                    Connection::complete(second, &second_done)
                        .ok()
                        .expect("second connect"),
                ),
                Ok(second) => (
                    Connection::complete(first, &second_done)
                        .ok()
                        .expect("crossed connect"),
                    second,
                ),
            };
            assert!(
                first.1.is_ok() && second.1.is_ok(),
                "both connects complete successfully"
            );
            Descriptor::close(first.0, session.scope().lifecycle());
            Descriptor::close(second.0, session.scope().lifecycle());
            assert!(
                rejected,
                "same-target completion from another native flight was accepted"
            );
        }),
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
