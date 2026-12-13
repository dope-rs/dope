use std::{cell::Cell, time::Duration};

use crate::common::driver::{
    Native as _,
    accept::{Cancel, Capture, Eof, Next, Owner},
};
use dope_core::{
    dope_sys::{
        engine::admit::Cancelled,
        io::reactor::{complete::flags::Flow, event::kind},
    },
    driver::{
        route::{KeyTag, Tag, indices::SlotIndex},
        schedule::ready,
        settings::{self, Config},
    },
    executor::{root::Runner as _, session::PROPAGATE},
};
use dope_test::{
    harness::Executor,
    setup::{profile, support::Targets as _},
};

pub mod common;

type Route = KeyTag<0>;
type Fixed = KeyTag<0, kind::Accept>;

/// Reuses the native slot before host close dispatch and rejects stale readiness.
#[test]
fn multishot_slot_reuse() {
    use dope_core::{
        Backend, Errno,
        dope_sys::io::socket::option::Source as _,
        io::event::{Kind, net::accept::Failure},
        io::socket::raw::Endpoint as _,
    };

    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<1, 2>());
    Executor::audit(config, [Fixed::ROUTE], |core, _: &mut (), _| {
        let driver = core.split().1;
        let target = driver.driver_ref().tuned_target::<Fixed>(SlotIndex::ZERO);
        let (spare, _) = Owner::listen(driver.context()).expect("spare");
        let (listener, address) = Owner::listen(driver.context()).expect("listen");
        driver.release(spare);
        let flights = driver
            .context()
            .try_slots::<Fixed, 2>()
            .expect("accept storage");
        let op = target.operation::<kind::Accept>();
        let stop = flights
            .accept(driver.context(), &listener, op)
            .expect("first fixed accept");
        assert!(matches!(
            stop.try_cancel(driver.context()),
            Ok(Cancelled::Submitted)
        ));
        let accept = flights
            .accept(driver.context(), &listener, op)
            .expect("multishot accept");
        let captured = Cell::new(None);
        let mut retiring = None;
        assert!(
            PROPAGATE
                .run(
                    core,
                    Capture {
                        flights: &flights,
                        done: &captured,
                    },
                    (),
                    |app| {
                        let Kind::Accept(done) = app
                            .run_turns(Duration::from_secs(1), Next(&captured))
                            .expect("fixed accept cancellation")
                        else {
                            unreachable!("cancel");
                        };
                        let (token, flow, result) = done.into_batch();
                        assert!(stop.matches(token));
                        assert_eq!(flow, Flow::Last);
                        assert!(matches!(result, Err(Failure::Syscall(Errno::CANCELED))));
                        let mut previous: Option<ready::Handle<'_>> = None;
                        for round in 0..10 {
                            let (mut peer, done) =
                                Next(&captured).connect(app, address).expect("accept peer");
                            let (token, flow, outcome) = done.into_batch();
                            assert!(accept.matches(token));
                            assert_eq!(flow, Flow::More);
                            let fd = outcome.expect("accepted slot");
                            assert_eq!(fd.index(), SlotIndex::ZERO);
                            if round == 1 {
                                Backend::reset::<Errno>(peer).expect("reset before slot reuse");
                                continue;
                            }
                            if round == 9 {
                                let (_peer, done) =
                                    Next(&captured).connect(app, address).expect("accept peer");
                                let (token, flow, outcome) = done.into_batch();
                                assert!(accept.matches(token));
                                assert_eq!(flow, Flow::Last);
                                assert!(matches!(outcome, Err(error) if error.is_resource()));
                                Backend::reset::<Errno>(peer).expect("reset before retirement");
                                retiring = Some(fd);
                                break;
                            }
                            let driver = fd.driver();
                            let current = fd.receiver();
                            current.activate();
                            assert!(!driver.ready().has_ready());
                            let ready =
                                driver.tuned_target::<KeyTag<1>>(SlotIndex::ZERO).dispatch();
                            current.set_target(ready);
                            if let Some(stale) = previous {
                                stale.activate();
                                assert!(!driver.ready().has_ready());
                            }
                            current.activate();
                            assert!(driver.ready().has_ready());
                            drop(fd);
                            assert!(!driver.ready().has_ready());
                            previous = Some(current);
                            assert_eq!(
                                app.run_turns(Duration::from_secs(1), Eof(&mut peer))
                                    .expect("close progress")
                                    .expect("closed peer"),
                                0,
                            );
                        }
                    },
                )
                .is_ok()
        );
        drop(accept);
        core.split().1.release(listener);
        drop(retiring.expect("last accepted slot held until native teardown"));
    });
}

#[test]
fn accepts_owned_fd() {
    use dope_core::{
        Backend, Errno,
        dope_sys::io::{fd::Fd as _, socket::Socket as _},
        driver::result::OwnedAccept,
        io::event::Kind,
    };
    use std::{io::Read as _, net::TcpStream, os::fd::AsFd as _};

    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    Executor::audit(config, [Route::ROUTE], |core, _: &mut (), _| {
        let driver = core.split().1;
        let (listener, address) = Owner::listen(driver.context()).expect("listen");
        let target = driver.driver_ref().tuned_target::<Route>(SlotIndex::ZERO);
        let flights = driver
            .context()
            .try_slots::<Route, 2>()
            .expect("accept storage");
        let op = target.operation::<kind::AcceptFd>();
        let stop = match flights.accept_fd::<false>(driver.context(), &listener, op) {
            Ok(accept) => accept,
            Err(OwnedAccept::Unsupported) => {
                driver.release(listener);
                return;
            }
            Err(error) => panic!("accept: {error:?}"),
        };
        stop.try_cancel(driver.context()).expect("cancel accept");
        let accept = flights
            .accept_fd::<true>(driver.context(), &listener, op)
            .expect("submit next accept");
        let captured = Cell::new(None);
        assert!(
            PROPAGATE
                .run(
                    core,
                    Capture {
                        flights: &flights,
                        done: &captured
                    },
                    (),
                    |app| {
                        let timeout = Duration::from_secs(1);
                        Cancel(&stop).check(
                            app.run_turns(timeout, Next(&captured))
                                .expect("canceled completion"),
                        );
                        for _ in 0..2 {
                            let mut peer = TcpStream::connect(address).expect("connect peer");
                            let done = app
                                .run_turns(timeout, Next(&captured))
                                .expect("accept completion");
                            let Kind::AcceptFd(done) = done else {
                                unreachable!("accept");
                            };
                            let (token, flow, fd) = done.into_batch();
                            assert_eq!(flow, Flow::More);
                            assert!(accept.matches(token));
                            let fd = fd.expect("accepted process fd");
                            assert_eq!(
                                Backend::send_now::<Errno>(fd.as_fd(), b"ready")
                                    .expect("send accepted socket"),
                                b"ready"
                            );
                            Backend::close::<Errno>(fd).expect("close accepted socket");
                            peer.set_read_timeout(Some(timeout)).expect("peer deadline");
                            let mut bytes = [0; 5];
                            peer.read_exact(&mut bytes).expect("response");
                            assert_eq!(&bytes, b"ready");
                            assert_eq!(peer.read(&mut bytes).expect("EOF"), 0);
                        }
                        let canceled = app
                            .run_turns(timeout, Cancel(&accept))
                            .expect("cancel submission")
                            .expect("cancel live accept");
                        assert_eq!(canceled, Cancelled::Submitted);
                        Cancel(&accept).check(
                            app.run_turns(timeout, Next(&captured))
                                .expect("terminal accept"),
                        );
                    }
                )
                .is_ok()
        );
        drop(accept);
        drop(stop);
        core.split().1.release(listener);
    });
}

#[test]
fn polls_owned_streams() {
    use dope_core::{
        Errno,
        dope_sys::io::socket::addr,
        driver::{
            retained::arm,
            schedule::ready::wake::stream::Range,
            settings::{claim, demands::slots::Slots},
        },
        io::event::Kind,
        io::socket::{
            self, Backlog, option,
            raw::{self, Endpoint as _},
        },
    };
    use std::{io::Read as _, net::TcpStream};

    type PollTag = KeyTag<0, kind::Poll>;
    let config = claim::Needs::new()
        .include(
            claim::Claim::new(settings::Routes::singleton::<Route>()).streams(Slots::fixed::<2>()),
        )
        .expect("stream claim")
        .apply_to(
            Config::for_profile::<profile::Datagram<2, 8>>()
                .with_files(settings::FileSlots::fixed::<0, 1>()),
        )
        .expect("stream config");
    Executor::audit(config, [Route::ROUTE], |core, _: &mut (), _| {
        let driver = core.split().1;
        let owner = driver.driver_ref();
        let span = Range::<Route>::get(owner).expect("stream range");
        let (listener, local) = match raw::Listener::bind(
            span,
            &socket::Inet::from(&common::LOCALHOST),
            Backlog::fixed::<8>(),
            &socket::Config::default(),
            option::Set::default(),
        ) {
            Ok(bound) => bound,
            Err(raw::BindError::Unsupported) => return,
            Err(error) => panic!("bind: {error:?}"),
        };
        let reply = owner.tuned_target::<Route>(SlotIndex::ZERO);
        let target = owner.tuned_target::<PollTag>(SlotIndex::ZERO);
        let mut poll = arm::State::new(target);
        let listen = driver
            .context()
            .try_slots::<PollTag, 1>()
            .expect("poll storage");
        let flights = driver
            .context()
            .try_slots::<Route, 1>()
            .expect("stream storage");
        // SAFETY: the owned listener lives through both poll completions.
        assert!(matches!(
            unsafe { listener.arm(driver.context(), &listen, poll.begin().expect("arm")) },
            arm::Submission::Armed
        ));
        let captured = Cell::new(None);
        let mut peers = [(); 2].map(|()| TcpStream::connect(local).expect("connect"));
        assert!(
            PROPAGATE
                .run(
                    core,
                    Capture {
                        flights: &listen,
                        done: &captured
                    },
                    (),
                    |app| {
                        let Kind::Poll(done) = app
                            .run_turns(Duration::from_secs(1), Next(&captured))
                            .expect("readable completion")
                        else {
                            unreachable!("poll");
                        };
                        let (token, readiness) = done.into_parts();
                        assert!(matches!(
                            poll.complete(token, Flow::Last),
                            arm::Disposition::Deliver
                        ));
                        assert_ne!(readiness.expect("readable").get() & libc::POLLIN as u32, 0);
                    },
                )
                .is_ok()
        );
        let mut peer = addr::Storage::empty();
        let first = listener
            .try_accept(reply.dispatch(), (&mut peer).into())
            .expect("peer accept");
        let address = peer.to_std().expect("peer address");
        let [left, right] = &mut peers;
        let (live, peer) = if left.local_addr().expect("peer address") == address {
            (left, right)
        } else {
            assert_eq!(right.local_addr().expect("peer address"), address);
            (right, left)
        };
        let next = owner.tuned_target::<Route>(SlotIndex::fixed::<1>());
        let fallback = listener
            .try_accept(next.dispatch(), addr::Output::NONE)
            .expect("accept");
        for client in [&mut *peer, &mut *live] {
            client
                .set_read_timeout(Some(Duration::from_secs(1)))
                .expect("deadline");
        }
        let mut last = [0];
        // SAFETY: the same socket remains owned through native write shutdown.
        let flight = unsafe { first.shutdown(core.split().1.context(), &flights, reply) }
            .expect("submit write shutdown");
        PROPAGATE
            .run(
                core,
                Capture {
                    flights: &flights,
                    done: &captured,
                },
                (),
                |app| {
                    let Kind::Send(done) = app
                        .run_turns(Duration::from_secs(1), Next(&captured))
                        .expect("write shutdown")
                    else {
                        unreachable!("send")
                    };
                    let (token, result) = done.into_parts();
                    assert!(flight.matches(token));
                    assert_eq!(result.expect("shutdown").into_raw(), 0);
                },
            )
            .expect("session");
        drop(flight);
        fallback.close().expect("close fallback socket");
        assert_eq!(live.read(&mut last).expect("write EOF"), 0);
        assert_eq!(peer.read(&mut last).expect("peer EOF"), 0);
        first.close().expect("close first socket");
        // SAFETY: the previous poll has terminated and this listener remains owned.
        let driver = core.split().1;
        assert!(matches!(
            unsafe { listener.arm(driver.context(), &listen, poll.begin().expect("rearm")) },
            arm::Submission::Armed
        ));
        poll.stop(driver);
        assert!(
            PROPAGATE
                .run(
                    core,
                    Capture {
                        flights: &listen,
                        done: &captured
                    },
                    (),
                    |app| {
                        let Kind::Poll(done) = app
                            .run_turns(Duration::from_secs(1), Next(&captured))
                            .expect("canceled poll")
                        else {
                            unreachable!("cancel");
                        };
                        let (token, result) = done.into_parts();
                        assert!(matches!(
                            poll.complete(token, Flow::Last),
                            arm::Disposition::Retiring
                        ));
                        assert_eq!(result, Err(Errno::CANCELED));
                    },
                )
                .is_ok()
        );
        listener.close().expect("close listener");
    });
}
