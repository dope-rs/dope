use dope_core::executor::root::Runner as _;

use crate::common::{
    driver::{Datagrams, Native as _, Retired},
    wake::Seen,
};
use dope_core::{
    dope_sys::engine::admit::Cancelled,
    driver::{
        route::{KeyTag, Tag, indices::SlotIndex},
        settings,
    },
    executor::{drive::clock, session},
    io::{datagram, fd::handles::Descriptor, socket::install::Install},
};
use dope_test::harness::Executor;
use dope_test::setup::{profile, support::Targets as _};
use dope_test::{alloc::Tracker, reclaim::Reports};
use std::{cell::Cell, net::UdpSocket, time::Duration};
use {
    dope_core::dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, kind},
    },
    o3::base::num::Epoch,
};

#[test]
fn keeps_next_datagram() {
    type Route = KeyTag<7>;
    let config = settings::Config::for_profile::<profile::Datagram<3, 8>>();
    Executor::audit(config, [crate::common::FRAMEWORK], |core, _: &mut (), _| {
        let driver = core.driver();
        let (socket, address) = Install::bind_udp(
            &mut *driver,
            crate::common::LOCALHOST,
            crate::common::DATAGRAM,
        )
        .expect("datagram socket");
        let peer = UdpSocket::bind(crate::common::LOCALHOST).expect("datagram peer");
        let local = peer.local_addr().expect("bound peer address");
        let target = driver
            .driver_ref()
            .tuned_target::<Route>(SlotIndex::ZERO)
            .operation::<kind::Recv>();
        let slots = driver.try_slots::<Route, 1>().expect("one receive flight");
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

        session::PROPAGATE.run(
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
            (), |app| {
                let mut keep = retained.iter_mut();
                let timeout = Duration::from_secs(1);
                Tracker::no_alloc(|| {
                    for (index, input) in (0..=receives).zip(inputs.into_iter().cycle()) {
                        sequence.set(index);
                        let expected = events.get() + 1;
                        if index == receives {
                            cancel.set(true);
                        } else {
                            assert_eq!(peer.send_to(input, address).expect("send datagram"), input.len());
                        }
                        app.run_turns(timeout, Seen::new(&events, expected))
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
                            let bound = clock::Bound::from(timeout);
                            while !app
                                .turn(bound)
                                .expect("return buffer")
                                .finish()
                                .expect("publish returned buffer")
                            {}
                        }
                        if finished.get() {
                            break;
                        }
                    }
                });
                assert!(finished.get());
                assert!(matches!(&retained[0], Some(datagram::Decoded::Packet { payload, .. }) if payload.as_ref() == b"12345678"));
            },
        )
        .expect("datagram owner retirement");
    });
}

#[test]
fn retires_routed() {
    type Route = KeyTag<7>;
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new(config, [crate::common::FRAMEWORK]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let (socket, _) = Install::bind_udp(
                &mut *driver,
                crate::common::LOCALHOST,
                crate::common::DATAGRAM,
            )
            .expect("bind receive socket");
            let target = driver
                .driver_ref()
                .tuned_target::<Route>(SlotIndex::ZERO)
                .operation::<kind::Recv>();
            let slots = driver.try_slots::<Route, 1>().expect("one receive flight");
            let flight = slots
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
            assert!(matches!(canceled, Cancelled::Submitted));
            let observed = Cell::new(0);

            session::PROPAGATE
                .run(
                    core,
                    Retired {
                        socket: Descriptor::from(socket),
                        flight,
                        observed: &observed,
                    },
                    (),
                    |app| {
                        app.run_turns(Duration::from_secs(1), Seen::new(&observed, 1))
                            .expect("routed cancellation");
                    },
                )
                .expect("routed owner retirement");
            assert_eq!(observed.get(), 1);
        })
        .expect("native retirement");
    let reports = reports.events().expect("valid reclamation");
    let [
        Reclaimed::RecvRoute {
            target,
            result,
            flow,
        },
    ] = reports
    else {
        unreachable!("reclamation")
    };
    assert_eq!(target.route(), <Route as Tag>::ROUTE);
    assert_eq!(target.slot(), SlotIndex::ZERO);
    assert_eq!(target.epoch(), Epoch::INITIAL);
    assert_eq!(*result, Err(dope_core::Errno::CANCELED));
    assert_eq!(*flow, Flow::Last);
}
