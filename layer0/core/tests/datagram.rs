pub mod common;

use common::{
    driver::{Datagrams, Retired},
    rt::profile,
    wake::Seen,
};
use dope_core::{
    dope_sys::engine::admit::Cancelled,
    driver::{
        retained::flight,
        route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex},
        settings,
    },
    executor::session,
    io::{datagram, fd::handles::Descriptor, socket::install::Install},
};
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, reclaim::Reports};
use std::{cell::Cell, net::UdpSocket, time::Duration};
use {
    dope_core::{
        dope_sys::io::reactor::{
            complete::flags::Flow,
            event::{Reclaimed, kind},
        },
        driver::route::kind::Any,
    },
    o3::base::num::Epoch,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn keeps_next_datagram() {
    type Route = KeyTag<7>;
    let config = settings::Config::for_profile::<profile::Datagram<3, 8>>()
        .with_domains(settings::Domain::ONE);
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config).run(&mut reports, |core| {
        let driver = core.driver();
        let (socket, address) =
            Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                .expect("datagram socket");
        let peer = UdpSocket::bind(common::LOCALHOST).expect("datagram peer");
        let local = peer.local_addr().expect("bound peer address");
        let target = driver
            .driver_ref()
            .targets::<Route>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL)
            .operation::<kind::Recv>();
        let slots = driver
            .storage()
            .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
            .expect("one receive flight")
            .slots();
        let flight = slots
            .recv_dgram(&mut *driver, &socket, target)
            .expect("receive admission");
        let inputs = [b"123456789".as_slice(), b"12345678", b"last"];
        let mut retained = [None, None, None];
        let receives = usize::from(u16::MAX) + 1 + retained.len();
        let sequence = Cell::new(0);
        let decoded = Cell::new(None);
        let finished = Cell::new(false);
        let cancel = Cell::new(false);
        let events = Cell::new(0);

        session::Session::run(
            core,
            Datagrams {
                socket: Descriptor::from(socket),
                flight,
                decoded: &decoded,
                sequence: &sequence,
                receives,
                finished: &finished,
                cancel: &cancel,
                events: &events,
            },
            |app| {
                let mut keep = retained.iter_mut();
                let timeout = Duration::from_secs(1);
                let usage = Tracker::during(|| {
                    for (index, input) in (0..=receives).zip(inputs.into_iter().cycle()) {
                        sequence.set(index);
                        let expected = events.get() + 1;
                        if index == receives {
                            cancel.set(true);
                        } else {
                            assert_eq!(peer.send_to(input, address).expect("send datagram"), input.len());
                        }
                        app.drive_on(timeout, Seen { count: &events, expected, first: None })
                            .expect("datagram completion");
                        let value = decoded.take();
                        if index == receives {
                            assert!(value.is_none());
                            break;
                        }
                        let valid = match input {
                            b"123456789" => matches!(&value, Some(datagram::Decoded::Truncated(_))),
                            _ => matches!(&value, Some(datagram::Decoded::Packet { source, payload }) if *source == local && payload.as_ref() == input),
                        };
                        assert!(valid, "unexpected datagram at receive {index}");
                        if index == 1 || index >= receives - 2 {
                            *keep.next().expect("three retained slots") = value;
                        } else {
                            drop(value);
                            app.complete(timeout.into()).expect("publish returned buffer");
                        }
                        if finished.get() {
                            break;
                        }
                    }
                });
                assert_eq!(usage, (0, 0));
                assert!(finished.get());
                assert!(matches!(&retained[0], Some(datagram::Decoded::Packet { payload, .. }) if payload.as_ref() == b"12345678"));
            },
        )
        .expect("datagram owner retirement");
    }, |native| native.expect("native retirement"));
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn retires_routed() {
    type Route = KeyTag<7>;
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config).run(
        &mut reports,
        |core| {
            let driver = core.driver();
            let (socket, _) = Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                .expect("bind receive socket");
            let target = driver
                .driver_ref()
                .targets::<Route>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .operation::<kind::Recv>();
            let slots = driver
                .storage()
                .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
                .expect("one receive flight")
                .slots();
            let mut flight = slots
                .recv_dgram(&mut *driver, &socket, target)
                .expect("submit receive");
            {
                let (_, life, schedule) = core.split();
                let mut turn = schedule.begin();
                let _commit = life
                    .commit(turn.reactor())
                    .expect("publish receive before cancellation");
            }
            let canceled = flight
                .try_cancel(core.driver())
                .expect("submit exact receive cancellation");
            assert!(matches!(canceled, Cancelled::Submitted | Cancelled::Queued));
            let observed = Cell::new(0);

            session::Session::run(
                core,
                Retired {
                    socket: Descriptor::from(socket),
                    flight,
                    observed: &observed,
                },
                |app| {
                    app.drive_on(
                        Duration::from_secs(1),
                        Seen {
                            count: &observed,
                            expected: 1,
                            first: None,
                        },
                    )
                    .expect("routed cancellation");
                },
            )
            .expect("routed owner retirement");
            assert_eq!(observed.get(), 1);
        },
        |native| native.expect("native retirement"),
    );
    let reports = reports.events().expect("valid reclamation");
    assert_eq!(reports.len(), 1);
    let (target, result, flow) = reports
        .iter()
        .find_map(|report| match report {
            Reclaimed::RecvRoute {
                target,
                result,
                flow,
            } => Some((target, result, flow)),
            _ => None,
        })
        .expect("expected routed receive retirement");
    assert_eq!(target.route(), <Route as Tag>::ROUTE);
    assert_eq!(target.slot(), SlotIndex::ZERO);
    assert_eq!(target.epoch(), Epoch::INITIAL);
    assert_eq!(*result, Err(dope_core::Errno::CANCELED));
    assert_eq!(*flow, Flow::Last);
}
