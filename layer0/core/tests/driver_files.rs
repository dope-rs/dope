use std::{cell::Cell, mem::MaybeUninit, time::Duration};

use dope_core::{
    driver::{
        retained::flight,
        route::{
            App as _, Epoch, FrameworkTag, KeyTag, Tag, Target, indices::SlotIndex, kind,
            table::Capacity,
        },
        settings,
    },
    executor::session,
    io::{
        event::net::socket::{Completion, Failure, Outcome},
        fd::{
            handles::{CreatedSlot, Creation, Descriptor},
            outbound::Reserved,
        },
        socket::{
            self,
            install::{self, Install, slot},
        },
    },
};
use dope_test::{
    reclaim::Reports,
    scope::{Driver, Run},
};
use o3::{depot::arena::slab::Vacancy, mem::slot as place};
use socket::Prepared as _;

use crate::common::{
    driver::Socket,
    file::Flushed,
    rt::{Runtime, finish},
    wake::Seen,
};

pub mod common;

type Route = KeyTag<7>;
const ONE: Capacity = settings::FileSlots::fixed::<0, 1>().outbound();
const TWO: Capacity = settings::FileSlots::fixed::<0, 2>().outbound();
const SIXTEEN: Capacity = settings::FileSlots::fixed::<0, 16>().outbound();

fn wait_socket<'d, Report: dope_core::io::Report>(
    session: &mut session::Session<'_, '_, 'd, (), Report>,
    owner: Target<'d, Route>,
) -> Completion<'d> {
    let done = Cell::new(None);
    let count = Cell::new(0);
    let mut finish = session::Completion::new();
    session
        .with_app(
            &mut finish,
            Socket {
                target: owner.operation::<kind::Socket>(),
                done: &done,
                count: &count,
            },
            |mut app| {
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

fn reclaim(session: &mut session::Session<'_, '_, '_, (), impl dope_core::io::Report>) {
    let address = ([127, 0, 0, 1], 0).into();
    let error = (Install::bind_udp(session.driver(), address, common::DATAGRAM))
        .err()
        .expect("retiring slots remain pinned until completion");
    assert!(matches!(
        error,
        install::Error::Slot(slot::Error::Retiring { available: 0 })
    ));

    session.drive(Flushed).expect("retired socket completion");
    let result = Install::bind_udp(session.driver(), address, common::DATAGRAM);
    assert!(
        result.is_ok(),
        "close completion releases the retired slots"
    );
    if let Ok((socket, _)) = result {
        Descriptor::close(Descriptor::from(socket), session.scope().lifecycle());
    }
}

#[test]
fn rejects_capacity_early() {
    let runtime = Runtime::quic::<2, 8>().file_slots(settings::FileSlots::fixed::<0, 1>());
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    runtime.with_scope(
        |scope| {
            let mut driver = scope.context();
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
                install::Error::Slot(slot::Error::Capacity { available: 0 })
            ));
            Descriptor::close(listener, scope.lifecycle());
        },
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn failed_bind_reuses_slots() {
    let held =
        std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).expect("occupied address");
    let address = held.local_addr().expect("bound address");
    let runtime = Runtime::quic::<2, 8>().file_slots(settings::FileSlots::fixed::<0, 1>());
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    runtime.with_scope(
        |scope| {
            let mut driver = scope.context();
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
                        fault,
                    }) if fault.code().get() == libc::EADDRINUSE
                ));
            }
        },
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn rejects_foreign_creator() {
    let runtime = Runtime::quic::<2, 8>();
    let mut reports = Reports::<_>::new(
        runtime.config(),
        [<FrameworkTag<kind::Any> as Tag>::ROUTE, Route::ID.into()],
    );
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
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
            let _first = Creation::try_new(&mut driver, &flights, request, stream)
                .expect("submit first socket creation");
            let mut first_done = MaybeUninit::uninit();
            let first_done =
                place::raw::Vacant::new(&mut first_done).insert(wait_socket(&mut session, own1));

            let mut driver = session.driver();
            let own2 = driver
                .driver_ref()
                .targets::<Route>()
                .bind(SlotIndex::from(1_u16), Epoch::INITIAL);
            let request = slots.bind(own2).expect("bind second slot");
            let mut second = MaybeUninit::uninit();
            let second = place::raw::Vacant::new(&mut second).insert(
                Creation::try_new(&mut driver, &flights, request, stream)
                    .expect("submit second socket creation"),
            );
            let mut second_done = MaybeUninit::uninit();
            let second_done =
                place::raw::Vacant::new(&mut second_done).insert(wait_socket(&mut session, own2));
            let (first_token, first_outcome) = Completion::consume(first_done);
            let first_made = match first_outcome {
                Outcome::Created(made) => Some(made),
                Outcome::Failed(_) => None,
            }
            .expect("first socket creation");
            let second = CreatedSlot::join(first_made, second, first_token)
                .err()
                .expect("different physical creation authorities must not activate");
            let (second_token, second_outcome) = Completion::consume(second_done);
            let second_made = match second_outcome {
                Outcome::Created(made) => Some(made),
                Outcome::Failed(_) => None,
            }
            .expect("second socket creation");
            let second = CreatedSlot::join(second_made, second, second_token);
            assert!(second.is_ok(), "second socket creation must succeed");
            drop(_first);
            drop(slots);
            if let Ok(second) = second {
                Descriptor::close(second, session.scope().lifecycle());
            }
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
fn drop_waits_for_result() {
    let runtime = Runtime::quic::<2, 8>().file_slots(settings::FileSlots::fixed::<15, 1>());
    let mut reports = Reports::<_>::new(
        runtime.config(),
        [<FrameworkTag<kind::Any> as Tag>::ROUTE, Route::ID.into()],
    );
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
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
                    let _create = Creation::try_new(&mut driver, &flights, request, stream)
                        .expect("submit socket creation");
                    assert!(matches!(slots.bind(owner), Err(Vacancy::Full)));
                }
                let done = wait_socket(&mut session, owner);
                assert!(
                    matches!(done.into_parts().1, Outcome::Failed(Failure::Retired)),
                    "released creation authority must retire its completion"
                );
            }
            session.drive(Flushed).expect("operation completion");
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
fn late_owner_joins_close() {
    let runtime = Runtime::quic::<2, 8>();
    let mut reports = Reports::<_>::new(
        runtime.config(),
        [<FrameworkTag<kind::Any> as Tag>::ROUTE, Route::ID.into()],
    );
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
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
                let _create = Creation::try_new(&mut driver, &flights, request, stream)
                    .expect("submit socket creation");
                let done = wait_socket(&mut session, owner);
                let outcome = done.into_parts().1;
                assert!(
                    matches!(&outcome, Outcome::Created(_)),
                    "socket creation must succeed"
                );
                drop(outcome);
            }
            reclaim(&mut session);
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
fn stale_creator_pins_slot() {
    let runtime = Runtime::quic::<2, 8>();
    let mut reports = Reports::<_>::new(
        runtime.config(),
        [<FrameworkTag<kind::Any> as Tag>::ROUTE, Route::ID.into()],
    );
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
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
                let _create = Creation::try_new(&mut driver, &flights, request, stream)
                    .expect("submit socket creation");
                wait_socket(&mut session, owner).into_parts().1
            };
            assert!(
                matches!(&created, Outcome::Created(_)),
                "socket creation must succeed"
            );
            if let Outcome::Created(created) = created {
                session.drive(Flushed).expect("submit close");
                assert!(
                    matches!(slots.bind(owner), Err(Vacancy::Full)),
                    "a stale creation proof must pin its exact slot"
                );
                drop(created);
            }
            session
                .drive(Flushed)
                .expect("release stale creation proof");
            let rebound = slots.bind(owner);
            assert!(
                rebound.is_ok(),
                "releasing both affine halves must release the slot"
            );
            assert!(matches!(slots.bind(owner), Err(Vacancy::Full)));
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
fn retiring_waits_close() {
    let runtime = Runtime::quic::<2, 8>();
    let mut reports = Reports::<_>::new(
        runtime.config(),
        [<FrameworkTag<kind::Any> as Tag>::ROUTE, Route::ID.into()],
    );
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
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
                let creating = place::raw::Vacant::new(&mut creating).insert(
                    Creation::try_new(&mut driver, &flights, request, stream)
                        .expect("submit socket creation"),
                );
                let done =
                    place::raw::Vacant::new(&mut done).insert(wait_socket(&mut session, owner));
                let (token, outcome) = Completion::consume(done);
                let made = match outcome {
                    Outcome::Created(made) => Some(made),
                    Outcome::Failed(_) => None,
                }
                .expect("socket creation");
                CreatedSlot::join(made, creating, token)
            };
            assert!(
                fd.is_ok(),
                "socket creation must finish with its creating authority"
            );
            if let Ok(fd) = fd {
                drop(fd);
                reclaim(&mut session);
            }
        }),
        &mut reports,
        finish,
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
