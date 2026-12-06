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

use common::{DATAGRAM, LOCALHOST, contract::reclaim::Canceled};
use dope_core::io::{fd::handles::Descriptor, socket::install::Install};

use crate::common::{
    driver::{Native as _, Open, Received, support::Targets as _},
    file::Inspect as _,
    wake::Seen,
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{cell::Cell, env::consts, net::UdpSocket, time::Duration};

use dope_core::{
    driver::{
        result::poll::Commit,
        route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, lease},
        schedule, settings,
    },
    executor::session,
};
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, reclaim::Reports};

use crate::common::{driver::support::ROUTE, rt::profile};

#[test]
fn reuses_odd_tail() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE)
        .with_files(settings::FileSlots::fixed::<0, 3>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core| {
            let (first, _) =
                Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("first socket");
            let (second, _) =
                Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("second socket");
            let (last, _) =
                Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("last socket");
            let slot = last.index();
            core.split().1.release(Descriptor::from(last));
            core.quiesce();
            let (reused, _) =
                Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("reused socket");
            assert!(reused.index() == slot);
            core.split().1.release(Descriptor::from(first));
            core.split().1.release(Descriptor::from(second));
            core.split().1.release(Descriptor::from(reused));
        })
        .expect("native retirement");
    reports.assert_empty();
}

#[test]
fn stale_ready_is_inert() {
    use common::{file::Activated, wake::Seen};
    use dope_core::executor::session;
    use std::cell::Cell;

    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core| {
            let site = core.driver().driver_ref();
            let old = site.tuned_target::<KeyTag<ROUTE>>(SlotIndex::ZERO);
            let new = site.tuned_target::<KeyTag<ROUTE>>(SlotIndex::from(1_u16));
            let (first, _) =
                Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("first socket");
            let physical = first.index();
            let stale = first.ready_handle();
            let (stale_to, alloc) = Tracker::usage(|| {
                stale.set_target(old.dispatch());
                stale.target()
            });
            assert_eq!(alloc, (0, 0));
            core.split().1.release(Descriptor::from(first));
            core.quiesce();
            let (second, _) =
                Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("reused socket");
            assert_eq!(second.index(), physical);
            let current = second.ready_handle();
            let ((), alloc) = Tracker::usage(|| {
                current.set_target(new.dispatch());
                stale.set_target(old.dispatch());
                stale_to.wake();
                assert!(!site.ready().has_ready());
                current.target().wake();
                assert!(site.ready().has_ready());
            });
            assert_eq!(alloc, (0, 0));
            let seen = Cell::new(0);

            session::PROPAGATE
                .run(
                    core,
                    Activated {
                        _fd: second.into(),
                        target: new.dispatch(),
                        seen: &seen,
                    },
                    |app| {
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &seen,
                                expected: 1,
                                first: None,
                            },
                        )
                        .expect("current descriptor activation")
                    },
                )
                .expect("descriptor owner retirement");
            assert_eq!(seen.get(), 1);
            assert!(!site.ready().has_ready());
        })
        .expect("native retirement");
    reports.assert_empty();
}

#[test]
fn drop_reclaims_slot() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);

    Executor((), config)
        .try_run(&mut reports, |core| {
            let slot = {
                let (first, _) =
                    Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("first socket");
                first.index()
            };
            core.quiesce();
            let (second, _) =
                Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("second socket");
            assert!(second.index() == slot);
            core.split().1.release(Descriptor::from(second));
        })
        .expect("native retirement");
    reports.assert_empty();
}

#[test]
#[ignore = "requires macOS and exclusive process descriptor accounting"]
fn close_before_fd_reuse() {
    assert_eq!(consts::OS, "macos", "requires kqueue");
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);

    Executor((), config)
        .try_run(&mut reports, |core| {
            let (new, new_key, _peer) = {
                let (_, driver, schedule) = core.split();
                let before = Open.collect(0..4096);
                let old = Install::bind_udp(driver.context(), LOCALHOST, DATAGRAM);
                let (old, old_addr) = old.expect("old socket");
                let old_slot = old.index();
                let opened = Open
                    .collect(0..4096)
                    .into_iter()
                    .filter(|fd| !before.contains(fd))
                    .collect::<Vec<_>>();
                assert_eq!(opened.len(), 1);
                let reused = opened[0];
                let old_key = old
                    .driver()
                    .targets::<KeyTag<2>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL);
                driver
                    .context()
                    .submit_recv(&old, old_key)
                    .expect("receive fixture");
                let peer = UdpSocket::bind("127.0.0.1:0").expect("datagram peer");
                assert!(peer.send_to(&[0x41; 32], old_addr).is_ok(), "send old");
                assert!(
                    driver
                        .wait(schedule.begin().reactor(), Some(Duration::from_secs(1)),)
                        .is_ok(),
                    "receive old"
                );

                driver.release(Descriptor::from(old));
                assert!(!Open.contains(reused));
                let new = Install::bind_udp(driver.context(), LOCALHOST, DATAGRAM);
                let (new, new_addr) = new.expect("new socket");
                assert!(new.index() == old_slot);
                assert!(Open.contains(reused));
                let new_key = new
                    .driver()
                    .targets::<KeyTag<1>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL);
                driver
                    .context()
                    .submit_recv(&new, new_key)
                    .expect("receive fixture");
                assert!(peer.send_to(b"new", new_addr).is_ok(), "send new");
                (new, new_key, peer)
            };
            let buffer = Cell::new(None);
            let count = Cell::new(0);

            session::PROPAGATE
                .run(
                    core,
                    Received {
                        sockets: [Descriptor::from(new)],
                        targets: [new_key.operation::<kind::Recv>()],
                        buffer: &buffer,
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
                        .expect("receive new");
                        let buffer = buffer.take().expect("receive completion");
                        assert_eq!(buffer.as_ref(), b"new");
                    },
                )
                .expect("new descriptor retirement");
        })
        .expect("native retirement");
    assert!(
        matches!(
            reports.events().expect("valid reclamation"),
            [Reclaimed::Recv {
                result: Ok(32),
                flow: Flow::More,
                ..
            }]
        ),
        "exact old receive retirement: {reports:?}"
    );
}

#[test]
fn close_retires_generation() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);

    Executor((), config)
        .try_run(&mut reports, |core| {
            let address = LOCALHOST;
            let old = Install::bind_udp(core.driver(), address, DATAGRAM);
            let (old, old_addr) = old.expect("old datagram slot");
            let slot = old.index();
            let peer = UdpSocket::bind(address).expect("datagram peer");
            let target = old
                .driver()
                .targets::<KeyTag<2>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let (_, life, ctl) = core.split();
            life.context()
                .submit_recv(&old, target)
                .expect("old receive");
            peer.send_to(b"old", old_addr).expect("send old generation");
            life.wait(ctl.begin().reactor(), Some(Duration::from_secs(1)))
                .expect("old receive completion");
            life.release(Descriptor::from(old));
            core.quiesce();
            let (current, addr2) = Install::bind_udp(core.driver(), address, DATAGRAM)
                .expect("generation-reused datagram slot");
            assert!(current.index() == slot);

            let target = current
                .driver()
                .targets::<KeyTag<1>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            core.driver()
                .submit_recv(&current, target)
                .expect("receive fixture");
            assert!(
                peer.send_to(b"current", addr2).is_ok(),
                "send to current generation"
            );
            let buffer = Cell::new(None);
            let count = Cell::new(0);

            session::PROPAGATE
                .run(
                    core,
                    Received {
                        sockets: [Descriptor::from(current)],
                        targets: [target.operation::<kind::Recv>()],
                        buffer: &buffer,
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
                        .expect("current generation receive");
                        let buffer = buffer.take().expect("current generation buffer");
                        assert_eq!(buffer.as_ref(), b"current");
                    },
                )
                .expect("current generation descriptor retirement");
        })
        .expect("native retirement");
    let mut events = reports.events().expect("valid reclamation").iter();
    assert!(matches!(
        events.next(),
        Some(Reclaimed::Recv {
            result: Ok(3),
            flow: Flow::More,
            ..
        })
    ));
    assert!(events.all(|event| dope_test::reclaim::Matches::matches(&Canceled, event)));
}

#[test]
#[ignore = "requires macOS kqueue"]
fn kqueue_defers_work() {
    assert_eq!(consts::OS, "macos", "requires kqueue");
    const REGISTRATIONS: usize = schedule::LIMIT + 1;
    let config = settings::Config::default()
        .with_files(settings::FileSlots::fixed::<0, { REGISTRATIONS as u32 }>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);

    Executor((), config)
        .try_run(&mut reports, |core| {
            {
                let (_, driver, ctl) = core.split();
                let mut sockets = Vec::with_capacity(REGISTRATIONS);
                for index in 0..REGISTRATIONS {
                    let socket = Install::bind_udp(driver.context(), LOCALHOST, DATAGRAM);
                    let (socket, _) = socket.expect("bind datagram");
                    let target = socket.driver().targets::<KeyTag<1>>().bind(
                        SlotIndex::try_from(index).expect("route slot"),
                        Epoch::INITIAL,
                    );
                    driver
                        .context()
                        .submit_recv(&socket, target)
                        .expect("receive fixture");
                    sockets.push(socket);
                }

                {
                    let mut turn = ctl.begin();
                    assert!(
                        matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)),
                        "commit one bounded changelist batch"
                    );
                    assert!(turn.is_exhausted());
                    assert!(
                        matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)),
                        "retain changes until the next turn"
                    );
                }
                {
                    let mut turn = ctl.begin();
                    assert!(
                        matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
                        "commit remaining changelist batch"
                    );
                }

                for socket in sockets {
                    driver.release(Descriptor::from(socket));
                }
            };
        })
        .expect("native retirement");
    reports.assert_empty();
}

#[test]
fn defers_maintenance() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>().with_files(
        settings::FileSlots::fixed::<0, { schedule::LIMIT as u32 + 1 }>(),
    );
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);

    Executor((), config)
        .try_run(&mut reports, |core| {
            {
                let (_, driver, ctl) = core.split();
                let address = LOCALHOST;
                {
                    let sockets = (0..=schedule::LIMIT)
                        .map(|_| {
                            Install::bind_udp(driver.context(), address, DATAGRAM)
                                .map(|(socket, _)| socket)
                        })
                        .collect::<Result<Vec<_>, _>>()
                        .expect("datagram slots");
                    assert_eq!(sockets.len(), schedule::LIMIT + 1);
                }
                drop(
                    lease::Owner::<KeyTag<17>>::try_reserve(driver.context())
                        .expect("deferred route")
                        .into_claim(),
                );

                {
                    let mut turn = ctl.begin();
                    for _ in 0..=schedule::LIMIT {
                        if turn.is_exhausted() {
                            break;
                        }
                        assert!(
                            matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)),
                            "defer maintenance beyond its reactor share"
                        );
                    }
                    assert!(turn.is_exhausted());
                    drop(
                        lease::Owner::<KeyTag<17>>::try_reserve(driver.context())
                            .expect("route retired beside descriptors")
                            .into_claim(),
                    );
                    assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)));
                    assert!(matches!(
                        lease::Owner::<KeyTag<17>>::try_reserve(driver.context()),
                        Err(lease::Error::Occupied)
                    ));
                }

                {
                    let mut turn = ctl.begin();
                    assert!(
                        matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
                        "commit remaining maintenance"
                    );
                    assert!(lease::Owner::<KeyTag<17>>::try_reserve(driver.context()).is_ok());
                }
            };
        })
        .expect("native retirement");
    reports.assert_empty();
}
