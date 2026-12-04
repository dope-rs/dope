use dope_core::driver::settings::Config;
pub mod common;

use common::{
    contract::reclaim::Canceled,
    driver::{CancelQueue, FullQueue, SocketQueue},
    rt::profile,
    wake::Seen,
};
use dope_core::{
    driver::{
        result::{SubmitCause, poll::Commit},
        retained::{
            flight::{self, cancel},
            raw,
        },
        route::{KeyTag, Tag, indices::SlotIndex},
        settings,
    },
    executor::{Build as _, session::Session},
    io::{
        fd::handles::Descriptor,
        socket::{Inet, install::Install, option, pending},
        transfer,
    },
};
use dope_test::reclaim::{Matches as _, Reports};
use o3::mem::slot;
use std::{array, cell::Cell, mem::MaybeUninit, net::UdpSocket, time::Duration};
use {
    dope_core::dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, kind},
    },
    o3::base::num::Epoch,
};

#[test]
fn full_queue_retries_once() {
    for wait in [false, true] {
        let config = Config::for_profile::<profile::Datagram<64, 2048>>()
            .with_queues(settings::QueueLayout::fixed::<8, 16>());
        let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
        ().run(
            config,
            (),
            (),
            &mut reports,
            |_, _, core| {
                let events = Cell::new(0);
                let (owner, expected) = {
                    let (_, driver, schedule) = core.split();
                    let mut turn = schedule.begin();
                    let sockets: [_; 8] = array::from_fn(|_| {
                        Install::bind_udp(driver.context(), common::LOCALHOST, common::DATAGRAM)
                            .expect("idle socket")
                            .0
                    });
                    let receives = driver
                        .context()
                        .storage()
                        .try_flights(flight::Need::<KeyTag<0>>::new(
                            flight::Capacity::fixed::<8>(),
                        ))
                        .expect("receive flights")
                        .slots();
                    let sends = driver
                        .context()
                        .storage()
                        .try_flights(flight::Need::<KeyTag<0>>::new(
                            flight::Capacity::fixed::<17>(),
                        ))
                        .expect("more flights than native queue")
                        .slots();
                    let targets = driver.driver_ref().targets::<KeyTag<0>>();
                    for (index, socket) in (0_u16..8).zip(&sockets) {
                        drop(
                            receives
                                .recv(
                                    driver.context(),
                                    socket,
                                    targets.bind(SlotIndex::from(index), Epoch::INITIAL),
                                )
                                .expect("fill SQ"),
                        );
                    }
                    let target = targets.bind(SlotIndex::fixed::<8>(), Epoch::INITIAL);
                    let mut admitted = 0;
                    for _ in 0..17 {
                        // SAFETY: the same descriptors and static payload remain owned
                        // by the installed application until native quiescence.
                        let sent = unsafe {
                            sends.try_send(
                                driver.context(),
                                &sockets[0],
                                transfer::View::prefix(b"retry"),
                                target,
                            )
                        };
                        match sent {
                            Ok(flight) => {
                                drop(flight);
                                admitted += 1;
                            }
                            Err(cause) => {
                                assert_eq!(cause.cause(), SubmitCause::Full);
                                break;
                            }
                        }
                    }
                    assert!(admitted < 17, "native queue fills before flight storage");
                    if wait {
                        driver
                            .wait(turn.reactor(), None)
                            .expect("native capacity retry does not wait for a CQE");
                        // SAFETY: the static payload and original descriptor remain
                        // with the installed owner through native quiescence.
                        drop(
                            unsafe {
                                sends.try_send(
                                    driver.context(),
                                    &sockets[0],
                                    transfer::View::prefix(b"retry"),
                                    target,
                                )
                            }
                            .expect("capacity available after wait"),
                        );
                    } else {
                        assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)));
                    }
                    assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)));
                    assert_eq!(
                        receives
                            .recv(driver.context(), &sockets[0], target)
                            .err()
                            .map(|cause| cause.cause()),
                        Some(SubmitCause::Full)
                    );
                    assert!(
                        matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)),
                        "flight capacity exhaustion does not request publication retry"
                    );
                    (
                        FullQueue {
                            sockets,
                            receives,
                            sends,
                            events: &events,
                        },
                        admitted + usize::from(wait),
                    )
                };
                Session::run(core, owner, |app| {
                    app.drive_on(
                        Duration::from_secs(1),
                        Seen {
                            count: &events,
                            expected,
                            first: None,
                        },
                    )
                    .expect("publication retry");
                })
                .expect("native owner retirement");
                assert_eq!(events.get(), expected, "idle receives have no CQE");
            },
            |native| native.expect("native retirement"),
        );
        for event in reports.events().expect("valid reclamation") {
            assert!(Canceled.matches(event), "{event:?}");
        }
    }
}

#[test]
fn cancel_retries_once() {
    let config = Config::for_profile::<profile::Datagram<64, 2048>>()
        .with_queues(settings::QueueLayout::fixed::<8, 8>());
    let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let events = Cell::new(0);
            let (owner, expected) = {
                let (_, driver, schedule) = core.split();
                let mut turn = schedule.begin();
                let sockets: [_; 16] = array::from_fn(|_| {
                    Install::bind_udp(driver.context(), common::LOCALHOST, common::DATAGRAM)
                        .expect("idle socket")
                        .0
                });
                let receives = driver
                    .context()
                    .storage()
                    .try_flights(flight::Need::<KeyTag<0>>::new(
                        flight::Capacity::fixed::<16>(),
                    ))
                    .expect("receive flights")
                    .slots();
                let targets = driver.driver_ref().targets::<KeyTag<0>>();
                let mut flights = Vec::with_capacity(16);
                for (index, socket) in (0_u16..16).zip(&sockets) {
                    if index == 8 {
                        assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)));
                    }
                    flights.push(
                        receives
                            .recv(
                                driver.context(),
                                socket,
                                targets.bind(SlotIndex::from(index), Epoch::INITIAL),
                            )
                            .expect("idle receive"),
                    );
                }
                let mut stopped = 0;
                for flight in &mut flights {
                    let outcome = flight.try_stop(driver.context()).expect("cancel admission");
                    if matches!(outcome, cancel::Outcome::Deferred) {
                        break;
                    }
                    assert!(
                        matches!(outcome, cancel::Outcome::Submitted),
                        "receive has no prior terminal"
                    );
                    stopped += 1;
                }
                assert!(
                    stopped < flights.len(),
                    "native cancellation capacity fills"
                );
                assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)));
                assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)));
                assert!(matches!(
                    flights[stopped].try_stop(driver.context()),
                    Ok(cancel::Outcome::Submitted)
                ));
                (
                    CancelQueue {
                        sockets,
                        flights,
                        events: &events,
                    },
                    stopped + 1,
                )
            };
            Session::run(core, owner, |app| {
                app.drive_on(
                    Duration::from_secs(1),
                    Seen {
                        count: &events,
                        expected,
                        first: None,
                    },
                )
                .expect("cancellation retry");
            })
            .expect("native owner retirement");
            assert_eq!(
                events.get(),
                expected,
                "only submitted cancellations complete"
            );
        },
        |native| native.expect("native retirement"),
    );
    for event in reports.events().expect("valid reclamation") {
        assert!(
            Canceled.matches(event)
                || matches!(event, Reclaimed::RecvRoute {
                    result: Err(error), flow: Flow::Last, ..
                } if *error == dope_core::Errno::CANCELED),
            "{event:?}"
        );
    }
}

#[test]
fn socket_retries_once() {
    let peer = UdpSocket::bind(common::LOCALHOST).expect("connect peer");
    let address = Inet::from(&peer.local_addr().expect("peer address"));
    let buffer = option::Buffer::try_from(4096_usize).expect("buffer size");
    let options = option::Set::new(Some(buffer), None, None, None, None, None, None);
    for connect in [false, true] {
        let config = Config::for_profile::<profile::Datagram<64, 2048>>()
            .with_queues(settings::QueueLayout::fixed::<8, 8>())
            .with_files(settings::FileSlots::fixed::<0, 32>());
        let mut reports = Reports::new(
            config,
            [<KeyTag<0> as Tag>::ROUTE, <KeyTag<1> as Tag>::ROUTE],
        );
        ().run(
            config,
            (),
            (),
            &mut reports,
            |_, _, core| {
                let events = Cell::new(0);
                let mut places =
                    [const { MaybeUninit::<pending::raw::Owner<'_, kind::Connect, ()>>::uninit() };
                        9];
                let mut started = Vec::with_capacity(8);
                let (idle, socket, expected) = {
                    let (_, driver, schedule) = core.split();
                    let mut turn = schedule.begin();
                    let idle: [_; 8] = array::from_fn(|_| {
                        Install::bind_udp(driver.context(), common::LOCALHOST, common::DATAGRAM)
                            .expect("idle socket")
                            .0
                    });
                    let sockets: [_; 9] = array::from_fn(|_| {
                        Install::bind_udp(driver.context(), common::LOCALHOST, common::DATAGRAM)
                            .expect("admission socket")
                            .0
                    });
                    let receives = driver
                        .context()
                        .storage()
                        .try_flights(flight::Need::<KeyTag<0>>::new(
                            flight::Capacity::fixed::<8>(),
                        ))
                        .expect("receive flights")
                        .slots();
                    let controls = driver
                        .context()
                        .storage()
                        .try_flights(flight::Need::<KeyTag<1>>::new(
                            flight::Capacity::fixed::<9>(),
                        ))
                        .expect("spare control flights")
                        .slots();
                    let targets = driver.driver_ref().targets::<KeyTag<0>>();
                    for (index, socket) in (0_u16..8).zip(&idle) {
                        drop(
                            receives
                                .recv(
                                    driver.context(),
                                    socket,
                                    targets.bind(SlotIndex::from(index), Epoch::INITIAL),
                                )
                                .expect("fill SQ"),
                        );
                    }
                    let targets = driver.driver_ref().targets::<KeyTag<1>>();
                    let mut selected = None;
                    for (socket, place) in sockets.into_iter().zip(&mut places) {
                        let index = socket.index();
                        let target = targets.bind(index, Epoch::INITIAL);
                        let fd = Descriptor::from(socket);
                        let result = if connect {
                            // SAFETY: the full aligned Connection backing begins with
                            // its sole initialized descriptor prefix.
                            let prefix = unsafe {
                                &mut *place.as_mut_ptr().cast::<MaybeUninit<Descriptor>>()
                            };
                            let fd = slot::raw::Vacant::new(prefix).insert(fd);
                            // SAFETY: address and exact descriptor remain retained through
                            // terminal completion or the application's native quiescence.
                            match unsafe {
                                raw::connect(
                                    driver.context(),
                                    &controls,
                                    target,
                                    &fd,
                                    &options,
                                    &address,
                                )
                            } {
                                Ok(flight) => {
                                    // SAFETY: the exact flight initializes this original
                                    // full Connection backing's previously vacant tail.
                                    started
                                        .push(unsafe { pending::raw::Owner::install(fd, flight) });
                                    continue;
                                }
                                Err(cause) => Err((fd.into_inner(), cause)),
                            }
                        } else {
                            option::Tuning::try_new(
                                driver.context(),
                                &controls,
                                target,
                                fd,
                                options,
                            )
                            .map(|tuning| {
                                match tuning {
                                    option::Tuning::Applied(fd) => Some(fd),
                                    option::Tuning::Pending(_) => None,
                                }
                                .expect("receive SQ is full")
                            })
                            .map_err(|error| error.into_parts())
                        };
                        selected = Some(match result {
                            Ok(fd) => (fd, false),
                            Err((fd, cause)) => {
                                assert_eq!(fd.index(), index, "rejection retains its descriptor");
                                let cause = match cause {
                                    pending::Cause::Submit(error) => Ok(error),
                                    pending::Cause::Option(error) => Err(error),
                                }
                                .expect("setsockopt succeeds");
                                assert_eq!(cause.cause(), SubmitCause::Full);
                                (fd, true)
                            }
                        });
                        break;
                    }
                    let (socket, retry) =
                        selected.expect("native capacity rejection or synchronous tuning");
                    if retry {
                        assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)));
                        assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)));
                    }
                    (idle, socket, started.len())
                };
                Session::run(
                    core,
                    SocketQueue {
                        idle,
                        started: &mut started,
                        socket,
                        events: &events,
                    },
                    |app| {
                        app.drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &events,
                                expected,
                                first: None,
                            },
                        )
                        .expect("socket publication retry");
                    },
                )
                .expect("native owner retirement");
                assert_eq!(events.get(), expected, "idle receives have no CQE");
            },
            |native| native.expect("native retirement"),
        );
        for event in reports.events().expect("valid reclamation") {
            assert!(Canceled.matches(event), "{event:?}");
        }
    }
}
