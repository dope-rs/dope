use dope_core::driver::settings::Config;
pub mod common;

use std::{cell, mem::MaybeUninit, net, time};

use dope_core::{
    driver::{retained::flight, route, route::indices::SlotIndex},
    executor::session::PROPAGATE,
    io::{fd::handles::Descriptor, socket::install::Install},
};
use dope_test::harness::Executor;
use dope_test::reclaim::Reports;
use o3::base::{cell::region, num::Epoch};
use o3::buffer::{resident::Domain, storage::provided::raw::Paid};

use crate::common::{contract::reclaim::Canceled, rt::profile};

#[test]
fn retires_send_before_drop() {
    use common::contract::provided::{
        Event::{Canceled, Dropped, Sent},
        IoReport, Payload,
    };
    use dope_core::{
        driver::{
            life::{Core, domain},
            storage::Roots,
        },
        io::transfer,
    };
    use dope_test::harness::observe::Trace;
    use o3::buffer::storage::provided::raw::Arena;
    use std::{mem, num::NonZeroU32};

    let order = Trace::new();
    let mut arena = Arena::try_allocate(NonZeroU32::MIN)
        .expect("slot")
        .initialize(());
    let mut place = domain::Place::default();
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let peer = net::UdpSocket::bind(common::LOCALHOST).expect("peer");
    peer.set_read_timeout(Some(time::Duration::from_secs(1)))
        .expect("read timeout");
    let socket = net::UdpSocket::bind(common::LOCALHOST).expect("sender");
    socket
        .connect(peer.local_addr().expect("peer address"))
        .expect("connect");
    let bytes = Vec::from(*b"retained");
    let pointer = bytes.as_ptr();
    let capacity = bytes.capacity();
    let owner = Payload {
        bytes,
        order: &order,
    };
    fn send<'a, 'd>(
        (owner, socket, peer, pointer, capacity): (
            Payload<'a>,
            net::UdpSocket,
            net::UdpSocket,
            *const u8,
            usize,
        ),
        Roots(root): Roots<'d, Arena<Payload<'a>>>,
        core: &mut Core<'_, 'd, (), IoReport<'a>>,
        domain: &'d mut Domain,
        seed: region::Seed<'d, ((), ())>,
    ) -> Result<(), dope_core::Errno> {
        let order = owner.order;
        let (_, driver, schedule) = core.split();
        let budget = domain.try_budget(capacity, seed).expect("budget");
        let loan = root
            .vacant()
            .expect("vacant")
            .try_insert(owner, capacity.try_into().expect("capacity"))
            .map_err(|error| error.discard())
            .expect("payload");
        let retained = loan
            .bill::<Paid<_>>()
            .into_shared()
            .try_account(budget)
            .expect("account");
        assert_eq!(retained.as_ref().as_ptr(), pointer);
        assert_eq!(budget.resident(), capacity);
        let (socket, _) =
            Install::adopt_udp(driver.context(), socket.into()).expect("adopt sender");
        let target = socket
            .driver()
            .targets::<route::KeyTag<1>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL);
        let slots = driver
            .context()
            .storage()
            .try_flights(flight::Need::<route::KeyTag<1>>::new(
                flight::Capacity::fixed::<2>(),
            ))
            .expect("send and receive flights")
            .slots();
        drop(
            slots
                .recv(driver.context(), &socket, target)
                .expect("pending receive"),
        );
        // SAFETY: the arena retains the original immutable bytes and the driver owns
        // the installed descriptor through the terminal send completion.
        drop(
            unsafe {
                slots.try_send(
                    driver.context(),
                    &socket,
                    transfer::View::prefix(retained.as_ref()),
                    target,
                )
            }
            .expect("send"),
        );
        let mut turn = schedule.begin();
        assert!(matches!(
            driver.commit(turn.reactor()),
            Ok(dope_core::driver::result::poll::Commit::Drained)
        ));
        let mut wire = [0; 8];
        assert_eq!(peer.recv(&mut wire).expect("UDP payload"), wire.len());
        assert_eq!(&wire, b"retained");
        assert!(root.pop_returned().is_none());
        assert!(order.values().expect("send still retained").is_empty());
        mem::forget(retained);
        mem::forget(socket);
        Err::<(), _>(dope_core::Errno::CANCELED)
    }
    let outcome = domain::Generation::try_new(config, &mut place)
        .unwrap_or_else(|error| panic!("driver: {:?}", error.kind()))
        .scope(
            &mut arena,
            (owner, socket, peer, pointer, capacity),
            send,
            &mut IoReport(&order),
        );
    assert!(matches!(outcome, Ok(Err(dope_core::Errno::CANCELED))));
    let events = order.values().expect("terminal events");
    assert!(
        matches!(
            &*events,
            [Sent, Canceled, Dropped] | [Canceled, Sent, Dropped]
        ),
        "{events:?}"
    );
}

#[test]
fn forgotten_account() {
    use common::{contract::provided::Forgotten, wake::Seen};

    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::new::<route::Route>(config, []);
    Executor((), config)
        .try_run(&mut reports, |core, domain: &mut Domain, seed| {
            let context = core.driver();
            let bytes = context.receive().buffer_len().into_nonzero().get() as usize;
            let budget = domain.try_budget(bytes, seed).expect("receive budget");
            let (socket, address) =
                Install::bind_udp(context, ([127, 0, 0, 1], 0).into(), common::DATAGRAM)
                    .expect("bind native receiver");
            let target = socket
                .driver()
                .targets::<route::KeyTag<1>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let slots = context
                .storage()
                .try_flights(flight::Need::<route::KeyTag<1>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("receive flight capacity")
                .slots();
            drop(
                slots
                    .recv(context, &socket, target)
                    .expect("native receive submission"),
            );
            let peer = net::UdpSocket::bind("127.0.0.1:0").expect("bind datagram peer");
            assert_eq!(
                peer.send_to(b"retained", address).expect("send datagram"),
                8
            );
            let count = cell::Cell::new(0);
            PROPAGATE
                .run(
                    core,
                    Forgotten {
                        socket: Descriptor::from(socket),
                        count: &count,
                        budget,
                        account: None,
                    },
                    (),
                    |app| {
                        app.drive(time::Duration::from_secs(1), Seen::new(&count, 1))
                            .expect("native receive");
                        assert_eq!(count.get(), 1);
                        let owner = app.inspect();
                        let resident = owner
                            .account
                            .as_ref()
                            .expect("receive account must survive owner leaks")
                            .as_ref()
                            .expect("retained receive accounting");
                        assert_eq!(owner.budget.resident(), *resident);
                    },
                )
                .expect("forgotten account owner retirement");
        })
        .expect("native retirement");
    assert!(
        matches!(reports.events(), Ok([])) || matches!(reports.matches_one(&Canceled), Ok(true)),
        "unexpected reclamation: {reports:?}"
    );
}

#[test]
fn resumes_owned_receive() {
    use common::driver::accept::{Capture, Next};
    use dope_core::{
        dope_sys::io::{
            reactor::event::{Kind, kind},
            socket::addr,
        },
        driver::{
            receive::Registration,
            schedule::ready::wake::stream::{Error, Lease, Range},
            settings::{FileSlots, Routes, claim, demands::slots::Slots},
        },
        io::socket::{
            self, option,
            raw::{self, Endpoint as _},
        },
    };
    use std::{
        io::Write as _,
        os::fd::{AsFd as _, AsRawFd as _},
        task::Poll,
    };

    type Route = route::KeyTag<0>;
    let config = claim::Needs::new()
        .include(claim::Claim::new(Routes::singleton::<Route>()).streams(Slots::fixed::<1>()))
        .expect("stream claim")
        .apply_to(
            Config::for_profile::<profile::Datagram<2, 8>>().with_files(FileSlots::fixed::<0, 1>()),
        )
        .expect("stream config");
    Executor::audit(
        config,
        [<Route as route::Tag>::ROUTE],
        |core, _: &mut (), _| {
            let driver = core.split().1;
            let owner = driver.driver_ref();
            let span = Range::<Route>::get(owner).expect("stream range");
            let bound = socket::Listener::bind(common::LOCALHOST).expect("bound socket");
            let opts = option::Set::new(
                None,
                None,
                Some(option::Switch::On),
                Some(option::Switch::On),
                None,
                None,
                None,
            );
            let (listener, local) = match raw::Listener::from_bound(span, bound, opts) {
                Ok(bound) => bound,
                Err(raw::BindError::Unsupported) => return,
                Err(error) => panic!("bind: {error:?}"),
            };
            let (fixed, addr) =
                Install::bind_udp(driver.context(), common::LOCALHOST, common::DATAGRAM)
                    .expect("fixed descriptor");
            let udp = net::UdpSocket::bind(common::LOCALHOST).expect("datagram peer");
            let route = owner.targets::<Route>();
            let fixed_op = route.bind(fixed.index(), Epoch::INITIAL);
            let handle = fixed.ready_handle();
            handle.set_target(fixed_op.dispatch());
            let fixed_rx = || Registration::try_acquire(handle).expect("fixed permit");
            let old = route.bind(SlotIndex::ZERO, Epoch::INITIAL);
            let lease = Lease::try_new(span, old.dispatch()).expect("old ready row");
            let stale = lease.target();
            drop(lease);
            let epoch = Epoch::INITIAL.checked_add(1 << 32).expect("high epoch");
            let target = route.bind(SlotIndex::ZERO, epoch);
            assert!(matches!(
                listener.try_accept(target.dispatch(), addr::Output::NONE),
                Err(raw::AcceptError::Io(error)) if error.is_block()
            ));
            let mut peer = net::TcpStream::connect(local).expect("peer");
            assert!(matches!(
                listener.try_accept(old.dispatch(), addr::Output::NONE),
                Err(raw::AcceptError::Ready(Error::Stale))
            ));
            let accepted = listener.accept(addr::Output::NONE).expect("accept");
            let mut place = MaybeUninit::uninit();
            let mut socket = listener
                .try_install(accepted, target.dispatch(), &mut place)
                .map_err(|(error, _)| error)
                .expect("ready row");
            let option = |level, kind| {
                let mut value = 0i32;
                let mut len = size_of::<i32>() as libc::socklen_t;
                // SAFETY: the accepted descriptor and both output objects stay live.
                assert_eq!(
                    unsafe {
                        libc::getsockopt(
                            socket.as_fd().as_raw_fd(),
                            level,
                            kind,
                            (&raw mut value).cast(),
                            &raw mut len,
                        )
                    },
                    0
                );
                value
            };
            assert_eq!(option(libc::SOL_SOCKET, libc::SO_KEEPALIVE), 0);
            listener.tune(&socket).expect("socket options");
            assert_eq!(option(libc::SOL_SOCKET, libc::SO_KEEPALIVE), 1);
            assert_eq!(option(libc::IPPROTO_TCP, libc::TCP_NODELAY), 1);
            let root = socket.get_mut().try_root().expect("connection task root");
            let ready = socket.receiver();
            let reg = || Registration::try_acquire(ready).expect("receive permit");
            let flights = driver
                .context()
                .storage()
                .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<2>()))
                .expect("receive storage")
                .slots();
            // SAFETY: the socket and flight storage outlive the terminal receive.
            let recv = unsafe { socket.submit_recv(driver.context(), &flights, target) }
                .expect("submit receive");
            let dgram = flights
                .recv_dgram(driver.context(), &fixed, fixed_op.operation::<kind::Recv>())
                .expect("submit datagram");
            let captured = cell::Cell::new(None);
            let timeout = time::Duration::from_secs(1);
            PROPAGATE
                .run(
                    core,
                    Capture {
                        flights: &flights,
                        done: &captured,
                    },
                    (),
                    |app| {
                        let buffers = [*b"abcdefgh", *b"ijklmnop"].map(|input| {
                            peer.write_all(&input).expect("input");
                            let Kind::RecvData(data) =
                                app.drive(timeout, Next(&captured)).expect("next buffer")
                            else {
                                unreachable!("recv");
                            };
                            let (token, _, buffer) = data.into_batch();
                            assert!(recv.matches(token));
                            buffer
                        });
                        peer.write_all(b"qrstuvwx").expect("last input");
                        let Kind::RecvExhausted(empty) =
                            app.drive(timeout, Next(&captured)).expect("exhaustion")
                        else {
                            unreachable!("exhausted");
                        };
                        let (token, _, proof) = empty.into_batch();
                        assert!(recv.matches(token));
                        match reg().exhausted(proof) {
                            Ok(Poll::Ready(attempt)) => attempt.commit(),
                            _ => unreachable!("register"),
                        }
                        assert!(matches!(reg().resume(), Ok(Poll::Pending)));

                        udp.send_to(b"fixed", addr).expect("datagram");
                        let Kind::RecvExhausted(empty) = app
                            .drive(timeout, Next(&captured))
                            .expect("fixed exhaustion")
                        else {
                            unreachable!("exhausted");
                        };
                        let (token, _, proof) = empty.into_batch();
                        assert!(dgram.matches(token));
                        match fixed_rx().exhausted(proof) {
                            Ok(Poll::Ready(attempt)) => attempt.commit(),
                            _ => unreachable!("register"),
                        }
                        assert!(matches!(fixed_rx().resume(), Ok(Poll::Pending)));

                        drop(buffers);
                        app.turn(timeout).expect("return native buffer");
                        assert!(matches!(
                            Registration::try_acquire(stale)
                                .expect("stale permit")
                                .cancel(),
                            Err(dope_core::driver::receive::Stale)
                        ));
                        match fixed_rx().resume() {
                            Ok(Poll::Ready(attempt)) => attempt.commit(),
                            _ => unreachable!("grant"),
                        }
                        match reg().resume() {
                            Ok(Poll::Ready(attempt)) => attempt.commit(),
                            _ => unreachable!("grant"),
                        }
                    },
                )
                .expect("session");
            drop(dgram);
            core.split().1.release(Descriptor::from(fixed));
            drop(recv);
            raw::Stream::retire(socket).expect("close connected socket");
            assert!(ready.wake().is_err());
            assert!(owner.ready().try_activate(root.key()).is_err());
        },
    );
}

#[test]
fn closes_rejected_streams() {
    use dope_core::{
        Errno,
        dope_sys::io::socket::addr,
        driver::{
            schedule::ready::wake::stream::{Error, Lease, Range},
            settings::{Routes, claim, demands::slots::Slots},
        },
        io::socket::{self, option, raw},
    };
    use std::io::Read as _;

    type Route = route::KeyTag<0>;
    let config = claim::Needs::new()
        .include(claim::Claim::new(Routes::singleton::<Route>()).streams(Slots::fixed::<1>()))
        .expect("stream claim")
        .resolve::<profile::Datagram<2, 8>>()
        .expect("stream config");
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let owner = core.driver().driver_ref();
            let range = Range::<Route>::get(owner).expect("stream range");
            let listener = socket::Listener::bind(common::LOCALHOST).expect("listener");
            let retries = option::Retries::try_from(i32::MAX as u32).expect("ABI value");
            let options = option::Set::new(None, None, None, None, None, None, Some(retries));
            let (listener, local) = match raw::Listener::from_bound(range, listener, options) {
                Ok(bound) => bound,
                Err(raw::BindError::Unsupported) => return,
                Err(error) => panic!("bind: {error:?}"),
            };
            let peers = [(); 2].map(|()| net::TcpStream::connect(local).expect("peer"));
            let target = owner
                .targets::<Route>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            assert!(matches!(
                listener.try_accept(target, addr::Output::NONE),
                Err(raw::AcceptError::Option(Errno::INVALID_ARGUMENT))
            ));
            let _held = Lease::try_new(range, target).expect("unspent row");
            let socket = listener.accept(addr::Output::NONE).expect("accept");
            let Err((Error::Occupied, socket)) =
                listener.try_install(socket, target, &mut MaybeUninit::uninit())
            else {
                unreachable!("row");
            };
            socket.close().expect("rejected socket");
            for mut peer in peers {
                peer.set_read_timeout(Some(time::Duration::from_secs(1)))
                    .expect("deadline");
                assert_eq!(peer.read(&mut [0]).expect("closed peer"), 0);
            }
        })
        .expect("retirement");
}
