use dope_core::driver::life;
use dope_core::executor::root::Runner as _;
use dope_core::{
    dope_sys::io::reactor::event::{Report, kind},
    io::event::Entry,
};
use std::{cell::Cell, mem::MaybeUninit, net, time::Duration};

use dope_core::{
    driver::{
        route::{KeyTag, Tag, Target, indices::SlotIndex, table::Capacity},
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
use dope_test::harness::Executor;
use dope_test::reclaim::Events;
use o3::{depot::arena::slab::Vacancy, mem::slot};
use socket::Prepared as _;

use crate::common::{
    driver::{Native as _, Rebind, Socket},
    wake::Seen,
};
use dope_test::setup::{profile, support::Targets as _};

use crate::common::driver::Quiesce as _;

type Route = KeyTag<7>;
const ONE: Capacity = settings::FileSlots::fixed::<0, 1>().outbound();
const TWO: Capacity = settings::FileSlots::fixed::<0, 2>().outbound();
const SIXTEEN: Capacity = settings::FileSlots::fixed::<0, 16>().outbound();

fn wait_socket<'d, R: Report<Event = <Events as Report>::Event>>(
    core: &mut life::Core<'_, 'd, (), R>,
    owner: Target<'d, Route>,
) -> Entry<'d, kind::Socket, Result<handles::CreatedSlot<'d>, Failure>> {
    let done = Cell::new(None);
    let count = Cell::new(0);

    session::PROPAGATE
        .run(
            core,
            Socket {
                target: owner.operation::<kind::Socket>(),
                done: &done,
                count: &count,
            },
            (),
            |app| {
                app.run_turns(Duration::from_secs(1), Seen::new(&count, 1))
                    .expect("socket creation wait");
            },
        )
        .expect("socket completion owner retirement");
    done.take().expect("socket completion")
}

#[test]
fn bind_admission() {
    let held = net::TcpListener::bind(crate::common::LOCALHOST).expect("occupied address");
    let busy = socket::Inet::from(&held.local_addr().expect("bound address"));
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    Executor::audit(config, [crate::common::FRAMEWORK], |core, _: &mut (), _| {
        let driver = core.driver();
        let config = socket::Config::default();
        let backlog = socket::Backlog::fixed::<1>();
        for _ in 0..2 {
            assert!(matches!(
                Install::bind_stream(driver, &busy, backlog, &config, &mut Default::default()),
                Err(install::Error::System {
                    operation: install::Operation::Bind,
                    fault,
                }) if fault.code().get() == libc::EADDRINUSE
            ));
        }
        let (listener, bound) = Install::bind_stream(
            driver,
            &socket::Inet::from(&crate::common::LOCALHOST),
            backlog,
            &config,
            &mut Default::default(),
        )
        .expect("bound listener");
        assert!(matches!(
            Install::bind_stream(
                driver,
                &socket::Inet::from(&bound),
                backlog,
                &config,
                &mut Default::default(),
            ),
            Err(install::Error::Slot(Error::Capacity { available: 0 }))
        ));
        core.split().1.release(listener);
    });
}

#[test]
fn rejects_foreign_creator() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit(
        config,
        [crate::common::FRAMEWORK, Route::ROUTE],
        |core, _: &mut (), _| {
            let driver = core.driver();
            let flights = driver.try_slots::<Route, 2>().expect("flight fixture");
            let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
            let slots =
                Reserved::<Route>::try_new(driver, TWO).expect("reserve two outbound slots");
            let own1 = driver.driver_ref().tuned_target::<Route>(SlotIndex::ZERO);
            let request = slots.bind(own1).expect("bind first slot");
            let _first = handles::Creation::try_new(&mut *driver, &flights, request, stream)
                .expect("submit first socket creation");
            let mut ready_a = MaybeUninit::uninit();
            let ready_a = slot::Vacant::new(&mut ready_a).insert(wait_socket(core, own1));

            let driver = core.driver();
            let own2 = driver
                .driver_ref()
                .tuned_target::<Route>(SlotIndex::from(1_u16));
            let request = slots.bind(own2).expect("bind second slot");
            let second = handles::Creation::try_new(&mut *driver, &flights, request, stream)
                .expect("submit second socket creation");
            let mut ready_b = MaybeUninit::uninit();
            let ready_b = slot::Vacant::new(&mut ready_b).insert(wait_socket(core, own2));
            let (key_a, result_a) = Entry::<kind::Socket, Result<_, _>>::consume(ready_a);
            let made_a = result_a.expect("first socket creation");
            let second = handles::CreatedSlot::join(made_a, second, key_a)
                .err()
                .expect("different physical creation authorities must not activate");
            let (key_b, result_b) = Entry::<kind::Socket, Result<_, _>>::consume(ready_b);
            let made_b = result_b.expect("second socket creation");
            let second = handles::CreatedSlot::join(made_b, second, key_b)
                .ok()
                .expect("second socket creation");
            drop(_first);
            drop(slots);
            core.split().1.release(second);
        },
    );
}

#[test]
fn drop_waits_for_result() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<15, 1>());
    Executor::audit(
        config,
        [crate::common::FRAMEWORK, Route::ROUTE],
        |core, _: &mut (), _| {
            let driver = core.driver();
            let flights = driver.try_slots::<Route, 1>().expect("flight fixture");
            let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
            {
                let slots =
                    Reserved::<Route>::try_new(driver, ONE).expect("reserve the outbound slot");
                let owner = driver.driver_ref().tuned_target::<Route>(SlotIndex::ZERO);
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
            core.quiesce();
        },
    );
}

#[test]
fn retiring_waits_close() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    for join in [false, true] {
        Executor::audit(
            config,
            [crate::common::FRAMEWORK, Route::ROUTE],
            |core, _: &mut (), _| {
                let driver = core.driver();
                let flights = driver.try_slots::<Route, 1>().expect("flight fixture");
                let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
                let slots = Reserved::<Route>::try_new(driver, SIXTEEN).expect("reserve all slots");
                let owner = driver.driver_ref().tuned_target::<Route>(SlotIndex::ZERO);
                let request = slots.bind(owner).expect("bind outbound slot");
                let creating = handles::Creation::try_new(driver, &flights, request, stream)
                    .expect("submit socket creation");
                let done = wait_socket(core, owner);
                if join {
                    let mut storage = MaybeUninit::uninit();
                    let done = slot::Vacant::new(&mut storage).insert(done);
                    let (token, outcome) = Entry::<kind::Socket, Result<_, _>>::consume(done);
                    let made = outcome.expect("socket creation");
                    let fd = handles::CreatedSlot::join(made, creating, token)
                        .ok()
                        .expect("matching creator");
                    drop(slots);
                    drop(fd);
                } else {
                    drop(done.into_parts().1.expect("socket creation"));
                    drop(creating);
                    drop(slots);
                }
                assert!(matches!(
                    Install::bind_udp(
                        core.driver(),
                        crate::common::LOCALHOST,
                        crate::common::DATAGRAM
                    ),
                    Err(install::Error::Slot(Error::Retiring { available: 0 }))
                ));
                session::PROPAGATE
                    .run(core, (), (), |app| {
                        let (_socket, _) = app
                            .run_turns(Duration::from_secs(1), Rebind)
                            .expect("drive descriptor retirement")
                            .expect("close completion releases the retired slots");
                    })
                    .expect("rebound socket retirement");
            },
        );
    }
}

#[test]
fn stale_creator_pins_slot() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit(
        config,
        [crate::common::FRAMEWORK, Route::ROUTE],
        |core, _: &mut (), _| {
            let driver = core.driver();
            let flights = driver.try_slots::<Route, 1>().expect("flight fixture");
            let stream = socket::Inet::from(&([127, 0, 0, 1], 9).into()).stream_spec();
            let slots = Reserved::<Route>::try_new(driver, ONE).expect("reserve one fixed slot");
            let owner = driver.driver_ref().tuned_target::<Route>(SlotIndex::ZERO);
            let created = {
                let request = slots.bind(owner).expect("bind outbound slot");
                let _create = handles::Creation::try_new(&mut *driver, &flights, request, stream)
                    .expect("submit socket creation");
                wait_socket(core, owner).into_parts().1
            };
            let created = created.expect("socket creation");
            core.quiesce();
            assert!(matches!(slots.bind(owner), Err(Vacancy::Full)));
            drop(created);
            core.quiesce();
            let rebound = slots.bind(owner);
            assert!(
                rebound.is_ok(),
                "releasing both affine halves must release the slot"
            );
            assert!(matches!(slots.bind(owner), Err(Vacancy::Full)));
        },
    );
}
