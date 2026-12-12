use dope_core::driver::settings::Config;
use std::{cell::Cell, time::Duration};
use {
    dope_core::dope_sys::io::reactor::{complete::flags::Flow, event::kind},
    o3::base::num::Epoch,
};
use {
    dope_core::{dope_sys::engine::admit::Cancelled, executor::root},
    std::task::Poll,
};

use crate::common::{
    driver::accept::{Capture, Eof, Next},
    rt::profile,
};
use dope_core::{
    driver::{
        retained::flight,
        route::{KeyTag, Tag, indices::SlotIndex},
        schedule::ready,
        settings,
    },
    executor::session::PROPAGATE,
    io::socket::{Listener, install::Install},
};
use dope_test::harness::Executor;

pub mod common;

/// Reuses the native slot before host close dispatch and rejects stale readiness.
#[test]
fn multishot_slot_reuse() {
    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<1, 2>());
    Executor::audit(config, [<KeyTag<0, kind::Accept> as Tag>::ROUTE], |core, _: &mut (), _| {
        let driver = core.split().1;
        let target = driver
            .driver_ref()
            .targets::<KeyTag<0, kind::Accept>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL);
        let spare = Listener::bind(common::LOCALHOST).expect("outbound slot");
        let (spare, _) = Install::adopt_bound(driver.context(), spare).expect("outbound install");
        let listener = Listener::bind(common::LOCALHOST).expect("listener");
        let (listener, address) =
            Install::adopt_bound(driver.context(), listener).expect("install listener");
        driver.release(spare);
        let flights = driver
            .context()
            .storage()
            .try_flights(flight::Need::<KeyTag<0, kind::Accept>>::new(
                flight::Capacity::fixed::<1>(),
            ))
            .expect("accept storage")
            .slots();
        let accept = flights
            .accept(
                driver.context(),
                &listener,
                target.operation::<kind::Accept>(),
            )
            .expect("multishot accept");
        let captured = Cell::new(None);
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
                        let mut previous: Option<ready::Handle<'_>> = None;
                        for round in 0..8 {
                            let (mut peer, done) =
                                Next(&captured).connect(app, address).expect("accept peer");
                            let (token, flow, outcome) = done.into_batch();
                            assert!(accept.matches(token));
                            assert_eq!(flow, Flow::More);
                            let fd = outcome.expect("accepted slot");
                            assert_eq!(fd.index(), SlotIndex::ZERO);
                            if round == 7 {
                                let (_peer, done) =
                                    Next(&captured).connect(app, address).expect("accept peer");
                                let (token, flow, outcome) = done.into_batch();
                                assert!(accept.matches(token));
                                assert_eq!(flow, Flow::Last);
                                assert!(matches!(outcome, Err(error) if error.is_resource()));
                            }
                            let driver = fd.driver();
                            let current = fd.ready_handle();
                            current.activate();
                            assert!(!driver.ready().has_ready());
                            let ready = driver
                                .targets::<KeyTag<1>>()
                                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                                .dispatch();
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
                                app.drive(Duration::from_secs(1), Eof(&mut peer))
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
    });
}

struct Cancel<'a, 'd>(&'a mut flight::Flight<'d, kind::AcceptFd>);

impl<'d> root::Root<'d> for Cancel<'_, 'd> {
    type Output = Cancelled;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, _, _, driver) = context.into_parts();
        Poll::Ready(
            this.get_mut()
                .0
                .try_cancel(driver)
                .expect("cancel live accept"),
        )
    }
}

#[test]
fn accepts_owned_fd() {
    use dope_core::{
        Backend, Errno,
        dope_sys::io::{fd::Fd as _, reactor::event::Kind, socket::Socket as _},
        driver::result::OwnedAccept,
    };
    use std::{io::Read as _, net::TcpStream, os::fd::AsFd as _};

    type Route = KeyTag<0>;
    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    Executor::audit(config, [Route::ROUTE], |core, _: &mut (), _| {
        let driver = core.split().1;
        let listener = Listener::bind(common::LOCALHOST).expect("listener");
        let (listener, address) =
            Install::adopt_bound(driver.context(), listener).expect("install listener");
        let target = driver
            .driver_ref()
            .targets::<Route>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL);
        let flights = driver
            .context()
            .storage()
            .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<2>()))
            .expect("accept storage")
            .slots();
        // SAFETY: the listener remains installed through the accepted completion.
        let mut stop = match unsafe {
            flights.accept_fd::<false>(
                driver.context(),
                &listener,
                target.operation::<kind::AcceptFd>(),
            )
        } {
            Ok(accept) => accept,
            Err(OwnedAccept::Unsupported) => {
                driver.release(listener);
                return;
            }
            Err(error) => panic!("accept: {error:?}"),
        };
        stop.try_cancel(driver.context()).expect("cancel accept");
        // SAFETY: the same listener remains installed until both operations complete.
        let mut accept = unsafe {
            flights.accept_fd::<true>(
                driver.context(),
                &listener,
                target.operation::<kind::AcceptFd>(),
            )
        }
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
                        let Kind::AcceptFd(done) = app
                            .drive(Duration::from_secs(1), Next(&captured))
                            .expect("canceled completion")
                        else {
                            unreachable!("cancel");
                        };
                        let (token, item) = done.into_parts();
                        let (flow, result) = item.into_parts();
                        assert_eq!(flow, Flow::Last);
                        assert!(stop.matches(token));
                        assert!(matches!(result, Err(Errno::CANCELED)));
                        for _ in 0..2 {
                            let mut peer = TcpStream::connect(address).expect("connect peer");
                            let done = app
                                .drive(Duration::from_secs(1), Next(&captured))
                                .expect("accept completion");
                            let Kind::AcceptFd(done) = done else {
                                unreachable!("accept");
                            };
                            let (token, item) = done.into_parts();
                            let (flow, fd) = item.into_parts();
                            assert_eq!(flow, Flow::More);
                            assert!(accept.matches(token));
                            let fd = fd.expect("accepted process fd");
                            assert_eq!(
                                Backend::send_now::<Errno>(fd.as_fd(), b"ready")
                                    .expect("send accepted socket"),
                                b"ready"
                            );
                            Backend::close::<Errno>(fd).expect("close accepted socket");
                            peer.set_read_timeout(Some(Duration::from_secs(1)))
                                .expect("peer deadline");
                            let mut bytes = [0; 5];
                            peer.read_exact(&mut bytes).expect("response");
                            assert_eq!(&bytes, b"ready");
                            assert_eq!(peer.read(&mut bytes).expect("EOF"), 0);
                        }
                        let canceled = app
                            .drive(Duration::from_secs(1), Cancel(&mut accept))
                            .expect("cancel submission");
                        assert_eq!(canceled, Cancelled::Submitted);
                        let Kind::AcceptFd(done) = app
                            .drive(Duration::from_secs(1), Next(&captured))
                            .expect("terminal accept")
                        else {
                            unreachable!("cancel");
                        };
                        let (token, item) = done.into_parts();
                        let (flow, result) = item.into_parts();
                        assert!(accept.matches(token));
                        assert_eq!(flow, Flow::Last);
                        assert!(matches!(result, Err(Errno::CANCELED)));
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
        dope_sys::io::{reactor::event::Kind, socket::addr},
        driver::{
            retained::arm,
            schedule::ready::wake::stream::Range,
            settings::{claim, demands::slots::Slots},
        },
        io::socket::{
            self, Backlog, option,
            raw::{self, Endpoint as _},
        },
    };
    use std::{io::Read as _, net::TcpStream};

    type Route = KeyTag<0>;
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
        let routes = owner.targets::<Route>();
        let reply = routes.bind(SlotIndex::ZERO, Epoch::INITIAL);
        let target = owner
            .targets::<PollTag>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL);
        let mut poll = arm::State::new(target);
        let listen = driver
            .context()
            .storage()
            .try_flights(flight::Need::<PollTag>::new(flight::Capacity::fixed::<1>()))
            .expect("poll storage")
            .slots();
        let flights = driver
            .context()
            .storage()
            .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<1>()))
            .expect("stream storage")
            .slots();
        // SAFETY: the owned listener lives through both poll completions.
        assert!(matches!(
            unsafe { listener.arm(driver.context(), &listen, poll.begin().expect("arm")) },
            arm::Submission::Armed
        ));
        let captured = Cell::new(None);
        let mut peers =
            [(); 2].map(|()| TcpStream::connect(local).expect("connect"));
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
                            .drive(Duration::from_secs(1), Next(&captured))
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
        assert!(
            peers
                .iter()
                .any(|peer| peer.local_addr().ok() == Some(address))
        );
        let next = routes.bind(SlotIndex::fixed::<1>(), Epoch::INITIAL);
        let fallback = listener
            .try_accept(next.dispatch(), addr::Output::NONE)
            .expect("accept");
        let (peer, live) = if peers[0].local_addr().expect("peer address") == address {
            let [live, peer] = &mut peers;
            (peer, live)
        } else {
            let [peer, live] = &mut peers;
            (peer, live)
        };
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
                        .drive(Duration::from_secs(1), Next(&captured))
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
                            .drive(Duration::from_secs(1), Next(&captured))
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
