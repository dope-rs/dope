use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Reclaimed, kind},
};
use dope_core::executor::root::Runner as _;

use common::{DATAGRAM, LOCALHOST, contract::reclaim::Canceled};
use dope_core::io::{fd::handles::Descriptor, socket::install::Install};

use crate::common::{
    driver::{Native as _, Received, SYNC_CLOSE},
    wake::Seen,
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{array, cell::Cell, net::UdpSocket, time::Duration};

use dope_core::{
    driver::{
        result::poll::Commit,
        route::{KeyTag, indices::SlotIndex},
        schedule, settings,
    },
    executor::session::{self, Permit},
};
use dope_test::harness::Executor;
use dope_test::{
    alloc::Tracker,
    reclaim::{Matches as _, Reports},
};

use dope_test::setup::{
    profile,
    support::{ROUTE, Targets as _},
};

#[test]
fn reuses_odd_tail() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 3>());
    Executor::audit(config, [common::FRAMEWORK], |core, _: &mut (), _| {
        let [first, second, last] = array::from_fn(|_| {
            Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM)
                .expect("outbound socket")
                .0
        });
        let slot = last.index();
        core.split().1.release(Descriptor::from(last));
        core.quiesce();
        let (reused, _) =
            Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("reused socket");
        assert!(reused.index() == slot);
        for socket in [first, second, reused] {
            core.split().1.release(Descriptor::from(socket));
        }
    });
}

#[test]
fn stale_ready_is_inert() {
    use common::{file::Activated, wake::Seen};
    use dope_core::{executor::session, io::socket::raw::Endpoint as _};
    use std::cell::Cell;

    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    Executor::audit(config, [common::FRAMEWORK], |core, _: &mut (), _| {
        let site = core.driver().driver_ref();
        let old = site.tuned_target::<KeyTag<ROUTE>>(SlotIndex::ZERO);
        let new = site.tuned_target::<KeyTag<ROUTE>>(SlotIndex::from(1_u16));
        let (first, _) =
            Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("first socket");
        let physical = first.index();
        let stale = first.receiver();
        let stale_to = Tracker::no_alloc(|| {
            stale.set_target(old.dispatch());
            stale.target()
        });
        core.split().1.release(Descriptor::from(first));
        core.quiesce();
        let (second, _) =
            Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("reused socket");
        assert_eq!(second.index(), physical);
        let current = second.receiver();
        Tracker::no_alloc(|| {
            current.set_target(new.dispatch());
            stale.set_target(old.dispatch());
            stale_to.wake();
            assert!(!site.ready().has_ready());
            current.target().wake();
            assert!(site.ready().has_ready());
        });
        let seen = Cell::new(0);

        session::PROPAGATE
            .run(
                core,
                Activated {
                    _fd: second.into(),
                    target: new.dispatch(),
                    seen: &seen,
                },
                (),
                |app| {
                    app.run_turns(Duration::from_secs(1), Seen::new(&seen, 1))
                        .expect("current descriptor activation")
                },
            )
            .expect("descriptor owner retirement");
        assert_eq!(seen.get(), 1);
        assert!(!site.ready().has_ready());
    });
}

#[test]
fn drop_reclaims_slot() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    Executor::audit(config, [common::FRAMEWORK], |core, _: &mut (), _| {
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
    });
}

#[test]
fn close_retires_generation() {
    use common::file::Identity;
    use dope_core::io::{
        fs::{
            Dir, OpenRequest, Submit,
            open::{Access, Creation, Options},
            path::Component,
        },
        socket::install,
    };
    use dope_test::harness::support::file::Directory;

    let root = Directory::try_new("late_open", Result::unwrap).expect("temporary directory");
    let dir = Dir::open(root.path()).expect("directory");
    let name = Component::parse_os("opened".as_ref()).expect("component");
    let request = OpenRequest::new(
        dir.confine_name(name).expect("confined name"),
        Options::new(Access::ReadWrite).creation(Creation::Exclusive),
    );
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let mut reports = Reports::new(config, [common::FRAMEWORK]);

    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let address = LOCALHOST;
            let old = Install::bind_udp(core.driver(), address, DATAGRAM);
            let (old, old_addr) = old.expect("old datagram slot");
            let slot = old.index();
            let peer = UdpSocket::bind(address).expect("datagram peer");
            let target = old.driver().tuned_target::<KeyTag<2>>(SlotIndex::ZERO);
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

            let target = current.driver().tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
            core.driver()
                .submit_recv(&current, target)
                .expect("receive fixture");
            assert!(
                peer.send_to(b"current", addr2).is_ok(),
                "send to current generation"
            );
            let buffer = Cell::new(None);
            let count = Cell::new(0);

            let held = session::PROPAGATE
                .run(
                    core,
                    Received {
                        sockets: [Descriptor::from(current)],
                        targets: [target.operation::<kind::Recv>()],
                        buffer: &buffer,
                        count: &count,
                    },
                    (),
                    |app| {
                        app.run_turns(Duration::from_secs(1), Seen::new(&count, 1))
                            .expect("current generation receive");
                        let buffer = buffer.take().expect("current generation buffer");
                        assert_eq!(buffer.as_ref(), b"current");
                        buffer
                    },
                )
                .expect("current generation descriptor retirement");
            core.quiesce();

            let (idle, _) =
                Install::bind_udp(core.driver(), address, DATAGRAM).expect("idle socket");
            let (_, life, ctl) = core.split();
            let target = idle.driver().tuned_target::<KeyTag<2>>(SlotIndex::ZERO);
            life.context()
                .submit_recv(&idle, target)
                .expect("hold earlier receive pending");
            let slots = life
                .context()
                .try_slots::<KeyTag<7>, 1>()
                .expect("open slot");
            let driver = life.driver_ref();
            let target = driver.tuned_target::<KeyTag<7>>(SlotIndex::ZERO);
            let open = Submit::new(&slots, Permit::driver(driver))
                .try_open_ref(life.context(), &request, target)
                .expect("open after receive");
            drop(open);
            life.wait(ctl.begin().reactor(), Some(Duration::from_secs(1)))
                .expect("later open completes first");
            let opened = Identity::try_new(&root.path().join("opened")).expect("opened file");
            assert!(opened.has_fd());
            drop(idle);
            assert!(matches!(
                Install::bind_udp(life.context(), address, DATAGRAM),
                Err(install::Error::Slot(install::slot::Error::Retiring {
                    available: 0
                }))
            ));
            core.quiesce();
            assert!(!opened.has_fd());
            let (next, _) =
                Install::bind_udp(core.driver(), address, DATAGRAM).expect("reuse after close");
            assert_eq!(next.index(), slot);
            assert_eq!(held.as_ref(), b"current");
            core.split().1.release(Descriptor::from(next));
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
    let mut opens = events.filter(|event| !Canceled.matches(event));
    assert!(matches!(
        opens.next(),
        Some(Reclaimed::Open {
            result: Ok(()),
            close: Some(Ok(())),
            flow: Flow::Last,
            ..
        })
    ));
    assert!(opens.next().is_none());
}

#[test]
fn kqueue_defers_work() {
    const REGISTRATIONS: usize = schedule::LIMIT + 1;
    let config = settings::Config::default()
        .with_files(settings::FileSlots::fixed::<0, { REGISTRATIONS as u32 }>());
    let mut reports = Reports::new(config, [common::FRAMEWORK]);

    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            {
                let (_, driver, ctl) = core.split();
                let mut sockets = Vec::with_capacity(REGISTRATIONS);
                for index in 0..REGISTRATIONS {
                    let socket = Install::bind_udp(driver.context(), LOCALHOST, DATAGRAM);
                    let (socket, _) = socket.expect("bind datagram");
                    let slot = SlotIndex::try_from(index).expect("route slot");
                    let target = socket.driver().tuned_target::<KeyTag<1>>(slot);
                    driver
                        .context()
                        .submit_recv(&socket, target)
                        .expect("receive fixture");
                    sockets.push(socket);
                }

                let mut turn = ctl.begin();
                if SYNC_CLOSE {
                    assert!(
                        matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)),
                        "commit one bounded changelist batch"
                    );
                    assert!(turn.is_exhausted());
                    assert!(
                        matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)),
                        "retain changes until the next turn"
                    );
                    let mut next = ctl.begin();
                    assert!(
                        matches!(driver.commit(next.reactor()), Ok(Commit::Drained)),
                        "commit remaining changelist batch"
                    );
                } else {
                    assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)));
                    assert!(!turn.is_exhausted());
                }

                for socket in sockets {
                    driver.release(Descriptor::from(socket));
                }
            };
        })
        .expect("native retirement");
    if SYNC_CLOSE {
        reports.assert_empty();
    } else {
        let retired = reports.events().expect("valid reclamation");
        assert_eq!(retired.len(), REGISTRATIONS);
        assert!(retired.iter().all(|event| Canceled.matches(event)));
    }
}
