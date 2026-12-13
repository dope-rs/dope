use std::{cell::Cell, time::Duration};

use crate::common::driver::{
    Native as _,
    accept::{Capture, Eof, Next, Owner},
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
                            assert_eq!(SlotIndex::from(fd.slot()), SlotIndex::ZERO);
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
    use o3::mem::slot;
    use std::{io::Read as _, mem::MaybeUninit, net::TcpStream};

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
            &socket::Inet::from(&crate::common::LOCALHOST),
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
        let captured = Cell::new(None);
        let timeout = Duration::from_secs(1);
        for cancel in [false, true] {
            let driver = core.split().1;
            assert!(matches!(
                unsafe { listener.arm(driver.context(), &listen, poll.begin().expect("arm")) },
                arm::Submission::Armed
            ));
            let mut peers = if cancel {
                poll.stop(driver);
                None
            } else {
                Some([(); 2].map(|()| TcpStream::connect(local).expect("connect")))
            };
            let Ok(Kind::Poll(done)) = PROPAGATE.run(
                core,
                Capture {
                    flights: &listen,
                    done: &captured,
                },
                (),
                |app| app.run_turns(timeout, Next(&captured)).expect("poll"),
            ) else {
                unreachable!("poll");
            };
            let (token, result) = done.into_parts();
            let action = poll.complete(token, Flow::Last);
            let Some([left, right]) = &mut peers else {
                assert!(matches!(action, arm::Disposition::Retiring));
                assert_eq!(result, Err(Errno::CANCELED));
                break;
            };
            assert!(matches!(action, arm::Disposition::Deliver));
            assert_ne!(result.expect("readable").get() & libc::POLLIN as u32, 0);
            let mut peer = addr::Storage::empty();
            let next = owner.tuned_target::<Route>(SlotIndex::fixed::<1>());
            let [first, fallback] = [(reply, (&mut peer).into()), (next, addr::Output::NONE)].map(
                |(target, output)| {
                    let accepted = listener.accept(output).expect("accept");
                    listener
                        .try_install(
                            accepted,
                            target,
                            slot::Vacant::new(&mut MaybeUninit::uninit()),
                        )
                        .map_err(|(error, _)| error)
                        .expect("stream")
                        .into_inner()
                },
            );
            let address = peer.to_std().expect("peer address");
            let (live, peer) = if left.local_addr().expect("peer address") == address {
                (left, right)
            } else {
                assert_eq!(right.local_addr().expect("peer address"), address);
                (right, left)
            };
            for client in [&mut *peer, &mut *live] {
                client.set_read_timeout(Some(timeout)).expect("deadline");
            }
            let flight = unsafe { first.shutdown(core.split().1.context(), &flights, reply) }
                .expect("submit write shutdown");
            let Ok(Kind::Send(done)) = PROPAGATE.run(
                core,
                Capture {
                    flights: &flights,
                    done: &captured,
                },
                (),
                |app| app.run_turns(timeout, Next(&captured)).expect("shutdown"),
            ) else {
                unreachable!("send");
            };
            let (token, result) = done.into_parts();
            assert!(flight.matches(token));
            assert_eq!(result.expect("shutdown").into_raw(), 0);
            drop(flight);
            fallback.close().expect("close fallback socket");
            assert_eq!(live.read(&mut [0]).expect("write EOF"), 0);
            assert_eq!(peer.read(&mut [0]).expect("peer EOF"), 0);
            first.close().expect("close first socket");
        }
        listener.close().expect("close listener");
    });
}
