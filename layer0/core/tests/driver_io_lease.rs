use crate::common::rt::finish;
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

use common::contract::reclaim::Canceled;
use dope_core::io::{
    fd::handles::Descriptor,
    socket::{Listener, install::Install},
};

use crate::common::driver::Native as _;

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{
    array,
    net::{TcpStream, UdpSocket},
    num,
    time::Duration,
};

use dope_core::{
    driver::{
        retained::flight,
        route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex},
        settings,
        storage::Resident,
    },
    io::event::net::accept,
};
use dope_test::{alloc::Tracker, reclaim::Reports};
use o3::buffer::raw::Policy as _;
use o3::buffer::storage::alloc::Error;
use o3::{
    alloc, buffer,
    buffer::{
        Residency as _, bytes::bounded::Value, hold, hold::scope::Deferred, resident, storage,
    },
};

use crate::common::rt::Runtime;

fn copy<'d, R: buffer::Source<'d>>(source: &R, budget: &resident::Budget<'d>) {
    let plan = Deferred::try_plan(source, budget, 1..4).expect("received range");
    let choice = hold::Policy::compact().can_share(plan.len(), plan.view());
    let charge = budget
        .try_charge(budget.available() - 2)
        .expect("reserve remaining credit");
    let result = plan.try_retain(choice);
    let error = result.err().expect("two bytes cannot admit three");
    assert!(matches!(error, hold::Error::Copy(Error::Budget(error))
        if error.into_parts() == (num::NonZero::<usize>::MIN.saturating_add(2), 2)));
    assert_eq!(plan.len(), 3);
    drop(charge);

    let result = Tracker::fail_after(0, || plan.try_retain(choice));
    let error = result.err().expect("copy allocation fails");
    assert!(matches!(
        error,
        hold::Error::Copy(Error::Allocation(alloc::Exhausted))
    ));
    assert_eq!(budget.resident(), 0);
    {
        let (held, activity) = Tracker::counts(|| plan.try_into(choice));
        let held = held.expect("retry retains the original admitted range");
        assert_eq!(activity, [1, 0]);
        assert_eq!(held.as_slice(), b"ype");
        assert_eq!(budget.resident(), 3);
    }
    assert_eq!(budget.resident(), 0);
}

#[test]
fn receive_binds_lease() {
    use common::{driver::Received, wake::Seen};
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};
    use std::cell::Cell;

    let runtime = Runtime::quic::<2, 8>();
    let mut reports = Reports::<_>::new(runtime.config(), [<FrameworkTag<Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let driver = session.driver();
            let (socket, address) =
                Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                    .expect("bind datagram");
            let target = socket
                .driver()
                .targets::<KeyTag<1>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            driver
                .submit_recv(&socket, target)
                .expect("receive fixture");
            let budget = driver
                .storage()
                .budget(Resident::bytes(3))
                .expect("copy budget");
            let peer = UdpSocket::bind(common::LOCALHOST).expect("datagram peer");
            let count = Cell::new(0);
            let buffer = Cell::new(None);
            let mut place = session::Completion::new();
            session
                .with_app(
                    &mut place,
                    Received {
                        sockets: [Descriptor::from(socket)],
                        targets: [target.operation::<kind::Recv>()],
                        buffer: &buffer,
                        count: &count,
                    },
                    |app| {
                        assert_eq!(peer.send_to(b"typed", address).expect("send"), 5);
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &count,
                                expected: 1,
                                first: None,
                            },
                        )
                        .expect("receive");
                        let buffer = buffer.take().expect("receive buffer");
                        assert_eq!(buffer.as_ref(), b"typed");
                        copy(&buffer, &budget);
                        let shared = Value::<storage::Shared<_>>::from(buffer);
                        copy(&shared, &budget);
                        assert_eq!(shared.as_ref(), b"typed");
                    },
                )
                .expect("receive owner retirement");
        }),
        &mut reports,
        finish,
    );
    reclaimed(&reports);
}

/// Releasing the final retained alias recycles its buffer while the second buffer remains live.
#[test]
fn account_recycles_owner() {
    use common::{driver::Received, wake::Seen};
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};
    use std::cell::Cell;

    let runtime = Runtime::quic::<2, 8>();
    let mut reports = Reports::<_>::new(runtime.config(), [<FrameworkTag<Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let driver = session.driver();
            let sockets: [_; 3] = array::from_fn(|index| {
                let (socket, address) =
                    Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                        .expect("bind datagram");
                let target = socket
                    .driver()
                    .targets::<KeyTag<1>>()
                    .bind(SlotIndex::from(index as u16), Epoch::INITIAL);
                driver
                    .submit_recv(&socket, target)
                    .expect("receive fixture");
                (
                    Descriptor::from(socket),
                    address,
                    target.operation::<kind::Recv>(),
                )
            });
            let [
                (sock1, addr1, recv1),
                (sock2, addr2, recv2),
                (sock3, addr3, recv3),
            ] = sockets;
            let alloc = driver.storage().allocator();
            let peer = UdpSocket::bind(common::LOCALHOST).expect("datagram peer");
            let count = Cell::new(0);
            let buffer = Cell::new(None);
            let mut place = session::Completion::new();
            session
                .with_app(
                    &mut place,
                    Received {
                        sockets: [sock1, sock2, sock3],
                        targets: [recv1, recv2, recv3],
                        buffer: &buffer,
                        count: &count,
                    },
                    |app| {
                        assert_eq!(peer.send_to(b"shared", addr1).expect("send first"), 6);
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &count,
                                expected: 1,
                                first: None,
                            },
                        )
                        .expect("first receive");
                        let first = buffer.take().expect("first payload");
                        assert_eq!(first.as_ref(), b"shared");
                        let ptr = first.as_ref().as_ptr();
                        let shared = Value::<storage::Shared<_>>::from(first);
                        let bytes = shared.resident();
                        let budget = alloc.try_budget(bytes).expect("resident budget domain");
                        let held = {
                            let retained = shared
                                .try_get(1..6, &budget)
                                .expect("accounted receive owner");
                            let held = retained
                                .try_clone()
                                .expect("retained edge must fit")
                                .project(1..4)
                                .expect("retained alias");
                            assert_eq!(retained.as_ref(), b"hared");
                            assert_eq!(held.as_ref(), b"are");
                            assert_eq!(budget.resident(), bytes);
                            held
                        };
                        drop(shared);
                        assert_eq!(budget.resident(), bytes);
                        assert_eq!(peer.send_to(b"second", addr2).expect("send second"), 6);
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &count,
                                expected: 2,
                                first: None,
                            },
                        )
                        .expect("second receive");
                        let second =
                            Value::<storage::Shared<_>>::from(buffer.take().expect("second payload"));
                        assert_eq!(held.as_ref(), b"are");
                        drop(held);
                        assert_eq!(budget.resident(), 0);
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &count,
                                expected: 2,
                                first: None,
                            },
                        )
                        .expect("return terminal receive buffer");
                        assert_eq!(peer.send_to(b"third", addr3).expect("send third"), 5);
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &count,
                                expected: 3,
                                first: None,
                            },
                        )
                        .expect("third receive");
                        let third = buffer.take().expect("third payload");
                        assert_eq!(third.as_ref(), b"third");
                        assert_eq!(
                            third.as_ref().as_ptr(),
                            ptr,
                            "the third receive reuses the exact terminally returned buffer"
                        );
                        assert_eq!(second.as_ref(), b"second");
                    },
                )
                .expect("receive owner retirement");
        }),
        &mut reports,
        finish,
    );
    reclaimed(&reports);
}

#[test]
fn accept_with_held_receive() {
    use common::{
        driver::{
            Received,
            accept::{Accepted, Receiving},
        },
        wake::Seen,
    };
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};
    use std::cell::Cell;

    let runtime = Runtime::quic::<2, 8>().file_slots(settings::FileSlots::fixed::<1, 2>());
    let mut reports = Reports::<_>::new(runtime.config(), [<FrameworkTag<Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let driver = session.driver();
            let (socket, address) =
                Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                    .expect("bind datagram");
            let target = driver
                .driver_ref()
                .targets::<KeyTag<1>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            driver.submit_recv(&socket, target).expect("receive");
            let recv = target.operation::<kind::Recv>();
            let listener = Listener::bind(common::LOCALHOST).expect("listener");
            let (listener, listen) =
                Install::adopt_bound(&mut *driver, listener).expect("install listener");
            let target = driver
                .driver_ref()
                .targets::<KeyTag<2, kind::Accept>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<2, kind::Accept>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("accept storage")
                .slots();
            let flight = flights
                .accept(&mut *driver, &listener, target.operation::<kind::Accept>())
                .expect("accept");
            let peer = UdpSocket::bind(common::LOCALHOST).expect("datagram peer");
            let count = Cell::new(0);
            let buffer = Cell::new(None);
            let accepts = Cell::new(0);
            let accepted = Cell::new(None);
            let mut place = session::Completion::new();
            session
                .with_app(
                    &mut place,
                    Receiving {
                        receive: Received {
                            sockets: [Descriptor::from(socket)],
                            targets: [recv],
                            buffer: &buffer,
                            count: &count,
                        },
                        accept: Accepted {
                            listener,
                            flight,
                            result: &accepted,
                            count: &accepts,
                        },
                    },
                    |app| {
                        let mut held = [None, None];
                        for (index, payload) in
                            [b"first".as_slice(), b"second"].into_iter().enumerate()
                        {
                            assert_eq!(
                                peer.send_to(payload, address).expect("send"),
                                payload.len()
                            );
                            app.drive_on(
                                Duration::from_secs(1),
                                Seen {
                                    count: &count,
                                    expected: index + 1,
                                    first: None,
                                },
                            )
                            .expect("receive buffer");
                            let buffer = buffer.take().expect("receive buffer");
                            assert_eq!(buffer.as_ref(), payload);
                            held[index] = Some(buffer);
                        }
                        let peer = TcpStream::connect(listen).expect("connect peer");
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &accepts,
                                expected: 1,
                                first: None,
                            },
                        )
                        .expect("accept with retained receive buffers");
                        assert!(accepted.take().is_some());
                        drop(held);
                        drop(peer);
                    },
                )
                .expect("receive and accept owner retirement");
        }),
        &mut reports,
        finish,
    );
    for event in reports.events().expect("valid reclamation") {
        assert!(matches!(event,
            Reclaimed::Recv { result: Err(error), flow: Flow::Last, .. }
            | Reclaimed::Accept {
                result: Err(accept::Failure::Syscall(error)), flow: Flow::Last, ..
            } if *error == dope_core::Errno::CANCELED
        ));
    }
}

#[test]
fn dispatch_retains_blocker() {
    use common::{driver::Blocked, wake::Seen};
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};
    use std::cell::Cell;

    let runtime = Runtime::quic::<2, 8>();
    let mut reports = Reports::<_>::new(runtime.config(), [<FrameworkTag<Any> as Tag>::ROUTE]);
    Driver::new(runtime.config()).run(
        (),
        Run::new(|_, mut session| {
            let driver = session.driver();
            let (socket, address) =
                Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                    .expect("bind datagram");
            let (spare, _) = Install::bind_udp(&mut *driver, common::LOCALHOST, common::DATAGRAM)
                .expect("bind spare datagram");
            let target = socket
                .driver()
                .targets::<KeyTag<1>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            driver
                .submit_recv(&socket, target)
                .expect("receive fixture");
            let peer = UdpSocket::bind(common::LOCALHOST).expect("datagram peer");
            assert_eq!(peer.send_to(b"direct", address).expect("send"), 6);
            let count = Cell::new(0);
            let buffer = Cell::new(None);
            let mut place = session::Completion::new();
            session
                .with_app(
                    &mut place,
                    Blocked {
                        socket: Descriptor::from(socket),
                        spare: Some(Descriptor::from(spare)),
                        buffer: &buffer,
                        count: &count,
                    },
                    |app| {
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &count,
                                expected: 2,
                                first: None,
                            },
                        )
                        .expect("blocked completion replay");
                        assert_eq!(count.get(), 2);
                        assert!(app.inspect().spare.is_none());
                        let buffer = buffer.take().expect("replayed receive buffer");
                        assert_eq!(buffer.as_ref(), b"direct");
                    },
                )
                .expect("receive owner retirement");
        }),
        &mut reports,
        finish,
    );
    reclaimed(&reports);
}

fn reclaimed(reports: &Reports<1>) {
    assert!(
        matches!(reports.events(), Ok([])) || matches!(reports.matches_one(&Canceled), Ok(true)),
        "unexpected reclamation: {reports:?}"
    );
}
