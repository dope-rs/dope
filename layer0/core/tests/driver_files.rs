use dope_core::driver::life;
use dope_core::executor::Build as _;
use std::{cell::Cell, mem::MaybeUninit, net, time::Duration};
use {
    dope_core::{
        dope_sys::io::reactor::event::{Entry, Report, kind},
        driver::route::kind::Any,
    },
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        retained::flight,
        route::{App as _, FrameworkTag, KeyTag, Tag, Target, indices::SlotIndex, table::Capacity},
        settings,
    },
    executor::session,
    io::{
        event::net::socket::Failure,
        fd::{handles, outbound::Reserved},
        socket::{
            self,
            install::{self, Install, slot::Error},
        },
    },
};
use dope_test::reclaim::{Events, Reports};
use o3::{depot::arena::slab::Vacancy, mem::slot};
use socket::Prepared as _;

use crate::common::{
    driver::{Rebind, Socket},
    file::Flushed,
    rt::profile,
    wake::Seen,
};

pub mod common;

type Route = KeyTag<7>;
const ONE: Capacity = settings::FileSlots::fixed::<0, 1>().outbound();
const TWO: Capacity = settings::FileSlots::fixed::<0, 2>().outbound();
const SIXTEEN: Capacity = settings::FileSlots::fixed::<0, 16>().outbound();

fn wait_socket<'d, R: Report<Event = <Events as Report>::Event>>(
    core: &mut life::Core<'_, 'd, (), R>,
    owner: Target<'d, Route>,
) -> Entry<flight::Complete<'d>, kind::Socket, Result<handles::CreatedSlot<'d>, Failure>> {
    let done = Cell::new(None);
    let count = Cell::new(0);

    session::Session::run(
        core,
        Socket {
            target: owner.operation::<kind::Socket>(),
            done: &done,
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
            .expect("socket creation wait");
        },
    )
    .expect("socket completion owner retirement");
    done.take().expect("socket completion")
}

fn reclaim(core: &mut life::Core<'_, '_, (), impl Report<Event = <Events as Report>::Event>>) {
    let error = (Install::bind_udp(core.driver(), common::LOCALHOST, common::DATAGRAM))
        .err()
        .expect("retiring slots remain pinned until completion");
    assert!(matches!(
        error,
        install::Error::Slot(Error::Retiring { available: 0 })
    ));

    session::Session::run(core, (), |app| {
        let (_socket, _) = app
            .drive_on(Duration::from_secs(1), Rebind)
            .expect("drive descriptor retirement")
            .expect("close completion releases the retired slots");
    })
    .expect("rebound socket retirement");
}

#[test]
fn rejects_capacity_early() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let config = socket::Config::default();
            let address = ([127, 0, 0, 1], 0).into();
            let result = Install::bind_stream(
                &mut *driver,
                address,
                socket::Backlog::fixed::<1>(),
                &config,
            );
            let (listener, bound) = result.expect("bound listener");
            let error =
                (Install::bind_stream(&mut *driver, bound, socket::Backlog::fixed::<1>(), &config))
                    .err()
                    .expect("descriptor admission must precede socket creation");
            assert!(matches!(
                error,
                install::Error::Slot(Error::Capacity { available: 0 })
            ));
            core.split().1.release(listener);
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn failed_bind_reuses_slots() {
    let held = net::TcpListener::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("occupied address");
    let address = held.local_addr().expect("bound address");
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            for _ in 0..2 {
                assert!(matches!(
                    Install::bind_stream(
                        &mut *driver,
                        address,
                        socket::Backlog::fixed::<1>(),
                        &socket::Config::default(),
                    ),
                    Err(install::Error::System {
                        operation: install::Operation::Bind,
                        fault, }) if fault.code().get() == libc::EADDRINUSE
                ));
            }
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn rejects_foreign_creator() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(
        config,
        [<FrameworkTag<Any> as Tag>::ROUTE, Route::ID.into()],
    );
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<2>()))
                .expect("flight fixture")
                .slots();
            let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
            let slots =
                Reserved::<Route>::try_new(&driver, TWO).expect("reserve two outbound slots");
            let own1 = driver
                .driver_ref()
                .targets::<Route>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let request = slots.bind(own1).expect("bind first slot");
            let _first = handles::Creation::try_new(&mut *driver, &flights, request, stream)
                .expect("submit first socket creation");
            let mut ready_a = MaybeUninit::uninit();
            let ready_a = slot::raw::Vacant::new(&mut ready_a).insert(wait_socket(core, own1));

            let driver = core.driver();
            let own2 = driver
                .driver_ref()
                .targets::<Route>()
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL);
            let request = slots.bind(own2).expect("bind second slot");
            let mut second = MaybeUninit::uninit();
            let second = slot::raw::Vacant::new(&mut second).insert(
                handles::Creation::try_new(&mut *driver, &flights, request, stream)
                    .expect("submit second socket creation"),
            );
            let mut ready_b = MaybeUninit::uninit();
            let ready_b = slot::raw::Vacant::new(&mut ready_b).insert(wait_socket(core, own2));
            let (key_a, result_a) = Entry::<_, kind::Socket, Result<_, _>>::consume(ready_a);
            let made_a = result_a.ok().expect("first socket creation");
            let second = handles::CreatedSlot::join(made_a, second, key_a)
                .err()
                .expect("different physical creation authorities must not activate");
            let (key_b, result_b) = Entry::<_, kind::Socket, Result<_, _>>::consume(ready_b);
            let made_b = result_b.ok().expect("second socket creation");
            let second = handles::CreatedSlot::join(made_b, second, key_b);
            assert!(second.is_ok(), "second socket creation must succeed");
            drop(_first);
            drop(slots);
            if let Ok(second) = second {
                core.split().1.release(second);
            }
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn drop_waits_for_result() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<15, 1>());
    let mut reports = Reports::<_>::new(
        config,
        [<FrameworkTag<Any> as Tag>::ROUTE, Route::ID.into()],
    );
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
                .expect("flight fixture")
                .slots();
            let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
            {
                let slots =
                    Reserved::<Route>::try_new(&driver, ONE).expect("reserve the outbound slot");
                let owner = driver
                    .driver_ref()
                    .targets::<Route>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL);
                {
                    let request = slots.bind(owner).expect("bind outbound slot");
                    let _create =
                        handles::Creation::try_new(&mut *driver, &flights, request, stream)
                            .expect("submit socket creation");
                    assert!(matches!(slots.bind(owner), Err(Vacancy::Full)));
                }
                let done = wait_socket(core, owner);
                assert!(
                    matches!(done.into_parts().1, Err(Failure::Retired)),
                    "released creation authority must retire its completion"
                );
            }
            core.drive(Flushed).expect("operation completion");
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn late_owner_joins_close() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(
        config,
        [<FrameworkTag<Any> as Tag>::ROUTE, Route::ID.into()],
    );
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
                .expect("flight fixture")
                .slots();
            let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
            {
                let slots =
                    Reserved::<Route>::try_new(&driver, SIXTEEN).expect("reserve every fixed slot");
                let owner = driver
                    .driver_ref()
                    .targets::<Route>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL);
                let request = slots.bind(owner).expect("bind outbound slot");
                let _create = handles::Creation::try_new(&mut *driver, &flights, request, stream)
                    .expect("submit socket creation");
                let done = wait_socket(core, owner);
                let outcome = done.into_parts().1;
                assert!(outcome.is_ok(), "socket creation must succeed");
                drop(outcome);
            }
            reclaim(core);
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn stale_creator_pins_slot() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(
        config,
        [<FrameworkTag<Any> as Tag>::ROUTE, Route::ID.into()],
    );
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
                .expect("flight fixture")
                .slots();
            let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
            let slots = Reserved::<Route>::try_new(&driver, ONE).expect("reserve one fixed slot");
            let owner = driver
                .driver_ref()
                .targets::<Route>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let created = {
                let request = slots.bind(owner).expect("bind outbound slot");
                let _create = handles::Creation::try_new(&mut *driver, &flights, request, stream)
                    .expect("submit socket creation");
                wait_socket(core, owner).into_parts().1
            };
            assert!(created.is_ok(), "socket creation must succeed");
            if let Ok(created) = created {
                core.drive(Flushed).expect("submit close");
                assert!(
                    matches!(slots.bind(owner), Err(Vacancy::Full)),
                    "a stale creation proof must pin its exact slot"
                );
                drop(created);
            }
            core.drive(Flushed).expect("release stale creation proof");
            let rebound = slots.bind(owner);
            assert!(
                rebound.is_ok(),
                "releasing both affine halves must release the slot"
            );
            assert!(matches!(slots.bind(owner), Err(Vacancy::Full)));
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn retiring_waits_close() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(
        config,
        [<FrameworkTag<Any> as Tag>::ROUTE, Route::ID.into()],
    );
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let driver = core.driver();
            let flights = driver
                .storage()
                .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
                .expect("flight fixture")
                .slots();
            let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
            let mut creating = MaybeUninit::uninit();
            let mut done = MaybeUninit::uninit();
            let fd = {
                let slots =
                    Reserved::<Route>::try_new(&driver, SIXTEEN).expect("reserve every fixed slot");
                let owner = driver
                    .driver_ref()
                    .targets::<Route>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL);
                let request = slots.bind(owner).expect("bind outbound slot");
                let creating = slot::raw::Vacant::new(&mut creating).insert(
                    handles::Creation::try_new(&mut *driver, &flights, request, stream)
                        .expect("submit socket creation"),
                );
                let done = slot::raw::Vacant::new(&mut done).insert(wait_socket(core, owner));
                let (token, outcome) = Entry::<_, kind::Socket, Result<_, _>>::consume(done);
                let made = outcome.ok().expect("socket creation");
                handles::CreatedSlot::join(made, creating, token)
            };
            assert!(
                fd.is_ok(),
                "socket creation must finish with its creating authority"
            );
            if let Ok(fd) = fd {
                drop(fd);
                reclaim(core);
            }
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
