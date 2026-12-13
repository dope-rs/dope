use crate::common::{
    contract::reclaim::Canceled,
    driver::{CancelQueue, FullQueue, Native as _, Quiesce as _, SYNC_CLOSE, SocketQueue},
    wake::Seen,
};
use dope_core::{
    dope_sys::{
        engine::admit,
        io::reactor::{complete::flags::Flow, event::Reclaimed},
    },
    driver::{
        result::{SubmitCause, poll::Commit},
        route::{KeyTag, Tag, indices::SlotIndex},
        settings::{Config, FileSlots, QueueLayout},
    },
    executor::{root::Runner as _, session::PROPAGATE},
    io::{
        fd::handles::Descriptor,
        socket::{Inet, install::Install, option, pending},
    },
};
use dope_test::harness::Executor;
use dope_test::reclaim::{Matches as _, Reports};
use dope_test::setup::profile;
use o3::base::num::Epoch;
use std::{array, cell::Cell, mem::MaybeUninit, net::UdpSocket, time::Duration};

const QUEUE: Config =
    Config::for_profile::<profile::Datagram<64, 2048>>().with_queues(QueueLayout::fixed::<8, 8>());

#[test]
fn full_queue_retries_once() {
    let config = QUEUE.with_queues(QueueLayout::fixed::<8, 16>());
    for wait in [false, true] {
        let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
        Executor((), config)
            .try_run(&mut reports, |core, _: &mut (), _| {
                let driver = core.driver();
                let queue = FullQueue {
                    sockets: array::from_fn(|_| {
                        Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM)
                            .expect("idle socket")
                            .0
                    }),
                    receives: driver.try_slots::<KeyTag<0>, 8>().expect("receive flights"),
                    sends: driver
                        .try_slots::<KeyTag<0>, 17>()
                        .expect("more flights than native queue"),
                };
                let (admitted, events) = queue
                    .try_run(core, wait, &mut MaybeUninit::uninit())
                    .expect("native publication and retry");
                if SYNC_CLOSE {
                    assert_eq!(admitted, 16);
                }
                assert_eq!(
                    events,
                    admitted + usize::from(wait),
                    "idle receives have no CQE"
                );
            })
            .expect("native retirement");
        for event in reports.events().expect("valid reclamation") {
            assert!(Canceled.matches(event), "{event:?}");
        }
    }
}

#[test]
fn receive_then_cancel() {
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
    let peer = UdpSocket::bind(crate::common::LOCALHOST).expect("sender");
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, driver, schedule) = core.split();
            let (socket, addr) = Install::bind_udp(
                driver.context(),
                crate::common::LOCALHOST,
                crate::common::DATAGRAM,
            )
            .expect("receiver");
            let slots = driver
                .context()
                .try_slots::<KeyTag<0>, 1>()
                .expect("one receive");
            let target = driver
                .driver_ref()
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let recv = slots
                .recv(driver.context(), &socket, target)
                .expect("receive");
            assert_eq!(peer.send_to(b"data", addr).expect("send"), 4);
            let mut turn = schedule.begin();
            driver
                .wait(turn.reactor(), Some(Duration::from_secs(1)))
                .expect("unread packet");
            assert!(matches!(
                recv.try_cancel(driver.context()),
                Ok(admit::Cancelled::Submitted)
            ));
            assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)));
            drop(recv);
            assert_eq!(
                slots
                    .recv(driver.context(), &socket, target)
                    .err()
                    .map(|error| error.cause()),
                Some(SubmitCause::Full)
            );
            core.quiesce();
            core.split().1.release(socket);
        })
        .expect("native retirement");
    assert!(
        matches!(
            reports.events().expect("valid reclamation"),
            [
                Reclaimed::Recv { echo, result: Ok(4), flow: Flow::More },
                Reclaimed::Recv { echo: last, result: Err(error), flow: Flow::Last }
            ] if echo == last && *error == dope_core::Errno::CANCELED
        ),
        "{reports:?}"
    );
}

#[test]
fn cancel_retries_once() {
    let mut reports = Reports::new(QUEUE, [<KeyTag<0> as Tag>::ROUTE]);
    Executor((), QUEUE)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let events = Cell::new(0);
            let (owner, expected) = {
                let (_, driver, schedule) = core.split();
                let mut turn = schedule.begin();
                let sockets: [_; 16] = array::from_fn(|_| {
                    Install::bind_udp(
                        driver.context(),
                        crate::common::LOCALHOST,
                        crate::common::DATAGRAM,
                    )
                    .expect("idle socket")
                    .0
                });
                let receives = driver
                    .context()
                    .try_slots::<KeyTag<0>, 16>()
                    .expect("receive flights");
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
                for flight in &flights {
                    let outcome = flight.try_cancel(driver.context());
                    if matches!(outcome, Err(admit::Error::Full(_))) {
                        break;
                    }
                    assert!(
                        matches!(outcome, Ok(admit::Cancelled::Submitted)),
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
                if SYNC_CLOSE {
                    assert_eq!(stopped, 8);
                }
                let owner = CancelQueue {
                    sockets,
                    flights,
                    stopped,
                    events: &events,
                };
                if !SYNC_CLOSE {
                    owner.retry_cancel(driver.context());
                }
                (owner, stopped + 1)
            };
            PROPAGATE
                .run(core, owner, (), |app| {
                    app.run_turns(Duration::from_secs(1), Seen::new(&events, expected))
                        .expect("cancellation retry");
                })
                .expect("native owner retirement");
            assert_eq!(
                events.get(),
                expected,
                "only submitted cancellations complete"
            );
        })
        .expect("native retirement");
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
    use o3::depot::array::Vec;

    let peer = UdpSocket::bind(crate::common::LOCALHOST).expect("connect peer");
    let address = Inet::from(&peer.local_addr().expect("peer address"));
    let buffer = option::Buffer::try_from(4096_usize).expect("buffer size");
    let options = option::Set::new(Some(buffer), None, None, None, None, None, None);
    let tuning = options.prepare();
    let config = QUEUE.with_files(FileSlots::fixed::<0, 32>());
    for connect in [false, true] {
        let mut reports = Reports::new(
            config,
            [<KeyTag<0> as Tag>::ROUTE, <KeyTag<1> as Tag>::ROUTE],
        );
        Executor((), config)
            .try_run(&mut reports, |core, _: &mut (), _| {
                let events = Cell::new(0);
                let mut started = Vec::<_, 8>::new();
                let (idle, socket, expected) = {
                    let (_, driver, schedule) = core.split();
                    let mut turn = schedule.begin();
                    let idle: [_; 8] = array::from_fn(|_| {
                        Install::bind_udp(
                            driver.context(),
                            crate::common::LOCALHOST,
                            crate::common::DATAGRAM,
                        )
                        .expect("idle socket")
                        .0
                    });
                    let sockets: [_; 9] = array::from_fn(|_| {
                        Install::bind_udp(
                            driver.context(),
                            crate::common::LOCALHOST,
                            crate::common::DATAGRAM,
                        )
                        .expect("admission socket")
                        .0
                    });
                    let receives = driver
                        .context()
                        .try_slots::<KeyTag<0>, 8>()
                        .expect("receive flights");
                    let controls = driver
                        .context()
                        .try_slots::<KeyTag<1>, 9>()
                        .expect("spare control flights");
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
                    for socket in sockets {
                        let index = socket.slot();
                        let target = targets.bind(index.into(), Epoch::INITIAL);
                        let fd = Descriptor::from(socket);
                        let fill = SYNC_CLOSE && started.len() < 8;
                        let result = if fill || connect {
                            match unsafe {
                                controls.try_connect(
                                    driver.context(),
                                    target,
                                    fd,
                                    &options,
                                    &address,
                                )
                            } {
                                Ok(owner) => {
                                    assert!(started.push(owner).is_ok());
                                    continue;
                                }
                                Err(cause) => Err(cause),
                            }
                        } else {
                            controls.tune(driver.context(), target, fd, tuning.as_ref())
                        };
                        selected = Some(match result {
                            Ok(option::Tuning::Applied(fd)) => (fd, false),
                            Ok(option::Tuning::Pending(_)) => unreachable!("pending"),
                            Err(error) => {
                                let (fd, cause) = error.into_parts();
                                assert_eq!(fd.slot(), index, "rejection retains its descriptor");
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
                    if SYNC_CLOSE {
                        assert_eq!((started.len(), retry), (8, true));
                    }
                    if retry {
                        assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Pending)));
                        assert!(matches!(driver.commit(turn.reactor()), Ok(Commit::Drained)));
                    }
                    (idle, socket, started.len())
                };
                PROPAGATE
                    .run(
                        core,
                        SocketQueue {
                            idle,
                            started: &mut started,
                            socket,
                            events: &events,
                        },
                        (),
                        |app| {
                            app.run_turns(Duration::from_secs(1), Seen::new(&events, expected))
                                .expect("socket publication retry");
                        },
                    )
                    .expect("native owner retirement");
                assert_eq!(events.get(), expected, "idle receives have no CQE");
            })
            .expect("native retirement");
        for event in reports.events().expect("valid reclamation") {
            assert!(Canceled.matches(event), "{event:?}");
        }
    }
}
