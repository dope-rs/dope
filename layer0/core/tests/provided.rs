use dope_core::driver::settings::Config;
pub mod common;

use std::{cell, net, time};

use dope_core::{
    driver::{retained::flight, route, route::indices::SlotIndex},
    executor::session::PROPAGATE,
    io::{fd::handles::Descriptor, socket::install::Install},
};
use dope_test::harness::Executor;
use dope_test::reclaim::Reports;
use o3::base::num::Epoch;

use crate::common::{contract::reclaim::Canceled, rt::profile};

#[test]
fn forgotten_account() {
    use common::{contract::provided::Forgotten, wake::Seen};

    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new::<route::Route>(config, []);
    Executor((), config)
        .try_run(&mut reports, |core| {
            let context = core.driver();
            let (socket, address) =
                Install::bind_udp(context, ([127, 0, 0, 1], 0).into(), common::DATAGRAM)
                    .expect("bind native receiver");
            let target = socket
                .driver()
                .targets::<route::KeyTag<1>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let slots = context
                .storage()
                .try_flights(flight::Need::<route::KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("receive flight capacity")
                .slots();
            drop(
                slots
                    .recv(context, &socket, target)
                    .expect("native receive submission"),
            );
            let peer = net::UdpSocket::bind("127.0.0.1:0").expect("bind datagram peer");
            assert_eq!(
                peer.send_to(b"retained", address).expect("send datagram"),
                8
            );
            let count = cell::Cell::new(0);
            PROPAGATE
                .run(
                    core,
                    Forgotten {
                        socket: Descriptor::from(socket),
                        count: &count,
                        account: None,
                    },
                    |app| {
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
                            .expect("receive account must survive owner leaks")
                            .as_ref()
                            .expect("retained receive accounting");
                        assert_eq!(budget.resident(), *resident);
                    },
                )
                .expect("forgotten account owner retirement");
        })
        .expect("native retirement");
    assert!(
        matches!(reports.events(), Ok([])) || matches!(reports.matches_one(&Canceled), Ok(true)),
        "unexpected reclamation: {reports:?}"
    );
}
