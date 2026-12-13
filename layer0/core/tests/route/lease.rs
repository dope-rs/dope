use std::{
    array,
    cell::Cell,
    net::{TcpStream, UdpSocket},
    time::Duration,
};

use dope_core::{
    dope_sys::io::reactor::event::kind,
    driver::{
        route::{KeyTag, indices::SlotIndex},
        settings,
    },
    executor::{root::Runner as _, session},
    io::{fd::handles::Descriptor, socket::install::Install},
};
use dope_test::{
    harness::Executor,
    reclaim::Reports,
    setup::{profile, support::Targets as _},
};
use o3::buffer::{self, Residency as _, raw::Freeze as _, storage::provided::raw::Paid};

use crate::common::{
    contract::reclaim::Canceled,
    driver::{
        Blocked, Native as _, Received,
        accept::{Accepted, Owner, Receiving},
    },
    wake::Seen,
};

/// Releasing the final retained alias recycles its buffer while the second buffer remains live.
#[test]
fn account_recycles_owner() {
    type Pair = (crate::common::Part<2>, crate::common::Part<3>);
    type Domains = <Pair as settings::Resource>::Domains;

    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new(config, [crate::common::FRAMEWORK]);
    Executor((), config)
        .try_run(&mut reports, |core, (a, b): &mut Domains, seed| {
            let (left, right) = seed.split();
            let copies = b[0].try_budget(3, right).expect("copy budget").any();
            let driver = core.driver();
            let sockets: [_; 3] = array::from_fn(|index| {
                let (socket, address) = Install::bind_udp(
                    &mut *driver,
                    crate::common::LOCALHOST,
                    crate::common::DATAGRAM,
                )
                .expect("bind datagram");
                let target = socket
                    .driver()
                    .tuned_target::<KeyTag<1>>(SlotIndex::from(index as u16));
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
            let peer = UdpSocket::bind(crate::common::LOCALHOST).expect("datagram peer");
            let count = Cell::new(0);
            let buffer = Cell::new(None);

            let copy = session::PROPAGATE
                .run(
                    core,
                    Received {
                        sockets: [sock1, sock2, sock3],
                        targets: [recv1, recv2, recv3],
                        buffer: &buffer,
                        count: &count,
                    },
                    (),
                    |app| {
                        assert_eq!(peer.send_to(b"shared", addr1).expect("send first"), 6);
                        app.run_turns(Duration::from_secs(1), Seen::new(&count, 1))
                            .expect("first receive");
                        let first = buffer.take().expect("first payload");
                        assert_eq!(first.as_ref(), b"shared");
                        let ptr = first.as_ref().as_ptr();
                        let shared = first.freeze().bill::<Paid<_>>();
                        let bytes = shared.resident();
                        let budget = a[1]
                            .try_budget(bytes, left)
                            .expect("resident budget domain");
                        let held = shared
                            .try_get(1..6, budget)
                            .expect("accounted receive owner")
                            .try_clone()
                            .expect("retained edge")
                            .project(1..4)
                            .expect("retained alias");
                        drop(shared);
                        assert_eq!((budget.resident(), copies.resident()), (bytes, 0));
                        assert_eq!(peer.send_to(b"typed", addr2).expect("send second"), 5);
                        app.run_turns(Duration::from_secs(1), Seen::new(&count, 2))
                            .expect("second receive");
                        let second = buffer.take().expect("second payload");
                        let range = buffer::View::new(&second)
                            .try_get(1..4)
                            .expect("received range");
                        let copy = copies.try_copy(&range).expect("copy receive bytes");
                        let second = second.freeze();
                        assert_eq!(held.as_ref(), b"are");
                        drop(held);
                        assert_eq!((budget.resident(), copies.resident()), (0, 3));
                        app.run_turns(Duration::from_secs(1), Seen::new(&count, 2))
                            .expect("return terminal receive buffer");
                        assert_eq!(peer.send_to(b"third", addr3).expect("send third"), 5);
                        app.run_turns(Duration::from_secs(1), Seen::new(&count, 3))
                            .expect("third receive");
                        let third = buffer.take().expect("third payload");
                        assert_eq!(third.as_ref(), b"third");
                        assert_eq!(
                            third.as_ref().as_ptr(),
                            ptr,
                            "the third receive reuses the exact terminally returned buffer"
                        );
                        assert_eq!(second.as_ref(), b"typed");
                        copy
                    },
                )
                .expect("receive owner retirement");
            assert_eq!(copy.as_ref(), b"ype");
        })
        .expect("native retirement");
    Canceled.check(&reports);
}

#[test]
fn accept_with_held_receive() {
    type Accept = KeyTag<2, kind::Accept>;
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<1, 2>());
    let mut reports = Reports::new(config, [crate::common::FRAMEWORK]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let (socket, address) = Install::bind_udp(
                &mut *driver,
                crate::common::LOCALHOST,
                crate::common::DATAGRAM,
            )
            .expect("bind datagram");
            let target = driver
                .driver_ref()
                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            driver.submit_recv(&socket, target).expect("receive");
            let recv = target.operation::<kind::Recv>();
            let (listener, listen) = Owner::listen(driver).expect("listen");
            let target = driver.driver_ref().tuned_target::<Accept>(SlotIndex::ZERO);
            let flights = driver.try_slots::<Accept, 1>().expect("accept storage");
            let flight = flights
                .accept(&mut *driver, &listener, target.operation::<kind::Accept>())
                .expect("accept");
            let peer = UdpSocket::bind(crate::common::LOCALHOST).expect("datagram peer");
            let count = Cell::new(0);
            let buffer = Cell::new(None);
            let accepts = Cell::new(0);
            let accepted = Cell::new(None);

            session::PROPAGATE
                .run(
                    core,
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
                    (),
                    |app| {
                        let mut held = [None, None];
                        for (index, payload) in
                            [b"first".as_slice(), b"second"].into_iter().enumerate()
                        {
                            assert_eq!(
                                peer.send_to(payload, address).expect("send"),
                                payload.len()
                            );
                            app.run_turns(Duration::from_secs(1), Seen::new(&count, index + 1))
                                .expect("receive buffer");
                            let buffer = buffer.take().expect("receive buffer");
                            assert_eq!(buffer.as_ref(), payload);
                            held[index] = Some(buffer);
                        }
                        let peer = TcpStream::connect(listen).expect("connect peer");
                        app.run_turns(Duration::from_secs(1), Seen::new(&accepts, 1))
                            .expect("accept with retained receive buffers");
                        assert!(accepted.take().is_some());
                        drop(held);
                        drop(peer);
                    },
                )
                .expect("receive and accept owner retirement");
        })
        .expect("native retirement");
    Canceled.network(reports.events().expect("native reclamation"));
}

#[test]
fn dispatch_retains_blocker() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new(config, [crate::common::FRAMEWORK]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let (socket, address) = Install::bind_udp(
                &mut *driver,
                crate::common::LOCALHOST,
                crate::common::DATAGRAM,
            )
            .expect("bind datagram");
            let (spare, _) = Install::bind_udp(
                &mut *driver,
                crate::common::LOCALHOST,
                crate::common::DATAGRAM,
            )
            .expect("bind spare datagram");
            let target = socket.driver().tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            driver
                .submit_recv(&socket, target)
                .expect("receive fixture");
            let peer = UdpSocket::bind(crate::common::LOCALHOST).expect("datagram peer");
            assert_eq!(peer.send_to(b"direct", address).expect("send"), 6);
            let count = Cell::new(0);
            let buffer = Cell::new(None);

            session::PROPAGATE
                .run(
                    core,
                    Blocked {
                        socket: Descriptor::from(socket),
                        spare: Cell::new(Some(Descriptor::from(spare))),
                        buffer: &buffer,
                        count: &count,
                    },
                    (),
                    |app| {
                        app.run_turns(Duration::from_secs(1), Seen::new(&count, 2))
                            .expect("blocked completion replay");
                        assert_eq!(count.get(), 2);
                        assert!(app.inspect().spare.take().is_none());
                        let buffer = buffer.take().expect("replayed receive buffer");
                        assert_eq!(buffer.as_ref(), b"direct");
                    },
                )
                .expect("receive owner retirement");
        })
        .expect("native retirement");
    Canceled.check(&reports);
}
