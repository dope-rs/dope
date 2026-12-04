use dope_core::driver::settings::Config;
pub mod common;

use common::{
    driver::{support::Targets as _, tuning::Connected},
    rt::profile,
    wake::Seen,
};
use dope_core::{
    dope_sys::io::reactor::event::kind,
    driver::{
        retained::flight,
        route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind::Any},
    },
    executor::{Build as _, session::Session},
    io::{
        fd::handles::Descriptor,
        socket::{Inet, install::Install, option, pending},
    },
};
use dope_test::reclaim::Reports;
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
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("connect flight")
                .slots();
            let (socket, _) = Install::adopt_udp(
                driver,
                source.try_clone().expect("observable source").into(),
            )
            .expect("source descriptor");
            let target = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            let mut place = MaybeUninit::<pending::raw::Owner<'_, kind::Connect, ()>>::uninit();
            // SAFETY: this is the full, correctly aligned repr(C) Owner backing;
            // only its Descriptor prefix is initialized before the flight is installed.
            let prefix = unsafe { &mut *place.as_mut_ptr().cast::<MaybeUninit<Descriptor>>() };
            let fd = slot::raw::Vacant::new(prefix).insert(Descriptor::from(socket));
            // SAFETY: the exact descriptor and fixed address outlive native completion.
            let flight = unsafe { flights.try_connect(driver, target, &fd, &options, &address) }
                .expect("connect submission");
            // SAFETY: the same full backing owns the matching descriptor and flight.
            let pending = unsafe { pending::raw::Owner::install(fd, flight) };
            let mut pending = [Some(pending)];
            let mut done = Ok([None]);
            let count = Cell::new(0);
            Session::run(
                core,
                Connected {
                    pending: &mut pending,
                    done: &mut done,
                    count: &count,
                },
                |app| {
                    app.drive_on(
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
                .try_cancel(core.driver())
                .expect("completed cancellation");
            let done = done
                .as_mut()
                .map_err(|event| {
                    let token = event.token();
                    (token.route(), token.slot(), token.epoch(), event.outcome())
                })
                .expect("matching connection completion");
            let done = done[0].take().expect("typed connection completion");
            let (socket, outcome) = pending::raw::Owner::complete(pending, &done)
                .ok()
                .expect("matching connect");
            assert_eq!(outcome, Ok(()));
            assert_eq!(source.peer_addr().expect("connected source"), peer);
            core.split().1.release(socket);
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn matches_native_flight() {
    let sources = [
        UdpSocket::bind(common::LOCALHOST).expect("first source"),
        UdpSocket::bind(common::LOCALHOST).expect("second source"),
    ];
    let dest = UdpSocket::bind(common::LOCALHOST).expect("dest");
    let address = Inet::from(&dest.local_addr().expect("dest address"));
    let options = option::Set::default();
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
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
            let mut places = [
                MaybeUninit::<pending::raw::Owner<'_, kind::Connect, ()>>::uninit(),
                MaybeUninit::uninit(),
            ];
            let mut pending = [None, None];
            let mut done = Ok([None, None]);
            let count = Cell::new(0);
            for (index, (source, place)) in sources.into_iter().zip(&mut places).enumerate() {
                let driver = core.driver();
                let (socket, _) =
                    Install::adopt_udp(driver, source.into()).expect("source descriptor");
                // SAFETY: each place is the full, aligned Connection storage and only
                // its repr(C) descriptor prefix is initialized before installation.
                let prefix = unsafe { &mut *place.as_mut_ptr().cast::<MaybeUninit<Descriptor>>() };
                let fd = slot::raw::Vacant::new(prefix).insert(Descriptor::from(socket));
                // SAFETY: the fixed address and original descriptor outlive both completions.
                let flight =
                    unsafe { flights.try_connect(driver, target, &fd, &options, &address) }
                        .expect("connect submission");
                // SAFETY: the supplied flight belongs to this exact initialized prefix.
                pending[index] = Some(unsafe { pending::raw::Owner::install(fd, flight) });
                Session::run(
                    core,
                    Connected {
                        pending: &mut pending,
                        done: &mut done,
                        count: &count,
                    },
                    |app| {
                        app.drive_on(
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
            let done = done
                .as_mut()
                .map_err(|event| {
                    let token = event.token();
                    (token.route(), token.slot(), token.epoch(), event.outcome())
                })
                .expect("matching connection completion");
            let [first_rx, next_rx] = done
                .each_mut()
                .map(|done| done.take().expect("typed connection completion"));
            let mismatch = pending::raw::Owner::complete(second, &first_rx);
            let rejected = mismatch.is_err();
            let (first, second) = match mismatch {
                Err(second) => (
                    pending::raw::Owner::complete(first, &first_rx)
                        .ok()
                        .expect("first connect"),
                    pending::raw::Owner::complete(second, &next_rx)
                        .ok()
                        .expect("second connect"),
                ),
                Ok(second) => (
                    pending::raw::Owner::complete(first, &next_rx)
                        .ok()
                        .expect("crossed connect"),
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
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
