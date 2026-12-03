use dope_core::{
    driver::life::creation,
    io::{fd::handles::Descriptor, socket::install::Install},
};

use crate::common::contract::{provided::Joined, reclaim::Canceled};

pub mod common;

use std::{cell, net, num, time};

use dope_core::driver::{
    life::domain, retained::flight, route, route::indices::SlotIndex, storage,
};
use dope_test::reclaim::{Events, Reports};
use o3::buffer::storage::provided;

use crate::common::rt::Runtime;

#[test]
fn joined_arenas() {
    let mut reports = Events(Vec::new());
    let drops = cell::Cell::new(0);
    let first = provided::raw::Arena::<_, _>::try_allocate(num::NonZero::<u32>::MIN)
        .expect("first arena")
        .initialize(());
    let second = provided::raw::Arena::<_, _>::try_allocate(num::NonZero::<u32>::MIN)
        .expect("second arena")
        .initialize(());
    let mut creation = creation::Attempt::new();
    let driver = creation.try_driver(Runtime::quic::<2, 8>().config());
    let driver = driver
        .map_err(|error| error.kind())
        .expect("driver creation");
    let mut teardown = domain::Teardown::default();
    let result = domain::Generation::new(driver).start(&mut teardown).scope(
        storage::Scope::new((first, second)),
        Joined(&drops),
        &mut reports,
    );
    let reports = reports.0;
    assert!(
        matches!(result, Ok(Ok((8, 0)))),
        "arenas reclaim before driver teardown"
    );
    assert_eq!(drops.get(), 2);

    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn forgotten_account() {
    use common::{contract::provided::Forgotten, rt::finish, wake::Seen};
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};

    let config = Runtime::quic::<2, 8>().config();
    let mut reports = Reports::new::<route::Route>(config, []);
    Driver::new(config).run(
        (),
        Run::new(|_, mut session| {
            let mut context = session.driver();
            let (socket, address) =
                Install::bind_udp(&mut *context, ([127, 0, 0, 1], 0).into(), common::DATAGRAM)
                    .expect("bind native receiver");
            let target = socket
                .driver()
                .targets::<route::KeyTag<1>>()
                .bind(SlotIndex::ZERO, route::Epoch::INITIAL);
            let slots = context
                .storage()
                .try_flights(flight::Need::<route::KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("receive flight capacity")
                .slots();
            drop(
                slots
                    .recv(&mut *context, &socket, target)
                    .expect("native receive submission"),
            );
            let peer = net::UdpSocket::bind("127.0.0.1:0").expect("bind datagram peer");
            assert_eq!(
                peer.send_to(b"retained", address).expect("send datagram"),
                8
            );
            let count = cell::Cell::new(0);
            let mut completion = session::Completion::new();
            session
                .with_app(
                    &mut completion,
                    Forgotten {
                        socket: Descriptor::from(socket),
                        count: &count,
                        account: None,
                    },
                    |mut app| {
                        app.drive_on(
                            time::Duration::from_secs(1),
                            Seen {
                                count: &count,
                                expected: 1,
                                first: None,
                            },
                        )
                        .expect("native receive");
                        assert_eq!(count.get(), 1);
                        let owner = app.inspect();
                        let (budget, resident) = owner
                            .account
                            .as_ref()
                            .expect("receive account must survive owner leaks");
                        assert_eq!(budget.resident(), *resident);
                    },
                )
                .expect("forgotten account owner retirement");
        }),
        &mut reports,
        finish,
    );
    assert!(
        matches!(reports.events(), Ok([])) || matches!(reports.matches_one(&Canceled), Ok(true)),
        "unexpected reclamation: {reports:?}"
    );
}
