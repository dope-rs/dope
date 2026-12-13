use std::{
    net::{Ipv4Addr, Shutdown, SocketAddr},
    num::NonZero,
    rc::Rc,
    task::Poll,
};

use dope::{
    core::{
        driver::{
            route::{Id, table::conn::Capacity},
            settings::Config,
        },
        executor::{drive, session::PROPAGATE},
    },
    manifold::{
        client::{
            attempt::{ConnectFault, queue::mailbox},
            conn::{self, open::Failure},
        },
        network::{
            conn::event::{self, ParkError, SendFailure},
            listener::conn::Transmit,
            wire::{Identity, domain},
        },
        timing::Balanced,
    },
    net::tcp::Tcp,
};
use dope_core::{Backend, dope_sys::io::socket::option::Source as _};
use dope_fiber::{
    net::{
        client::{ConnectError, Plan},
        error::{
            Write,
            read::{Edge, Local, Read},
        },
        read,
    },
    session::Drive as _,
    task::{PollFn, Task},
};
use dope_test::{
    harness::{
        Executor, GUARD,
        peer::{self, TcpAcceptor, TcpScript},
        scenario,
        signals::{Gate, Progress as _},
    },
    turn::{self, Reach as _},
};
use o3::{
    buffer::write::consume::Consume as _,
    depot::{Bounds, arena::slab::Vacancy, queue::tagged::entry},
};

pub mod common;
use common::{
    First,
    network::rounds::{
        CopyTo as _,
        client::{
            Runtime as _,
            fault::{
                Error,
                capacity::{BUFFER_CAP, State, TERMINAL_AFTER_BUFFER_CAP},
                late, open, park,
                read::Context,
                read::Wire,
                send,
            },
        },
    },
    poll::Probe as _,
};

const CAUSE: &str = "domain-borrowed terminal failure";

#[test]
fn failed_dial_reuses_slot() {
    let setup = Config::for_profile::<Balanced>();
    let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
        let port = plan.try_build(core.driver().storage()).expect("port");
        let link = port
            .machine(core.driver(), First::key(seed))
            .expect("machine");
        PROPAGATE
            .run(core, link, scenario::TIMEOUT, |app| {
                let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
                for _ in 0..2 {
                    let result = app.drive((), port.connect(addr)).expect("dial");
                    assert!(matches!(
                        result,
                        Err(ConnectError::Transport(ConnectFault::Transport(
                            event::ConnectError::Connect(_)
                        )))
                    ));
                }
            })
            .expect("client teardown");
    });
}

#[test]
fn keeps_receive_rejection() {
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let addr = listener.local_addr().expect("address");
    let state = park::State::default();
    let plan = Plan::<Tcp, park::Wire>::new(Capacity::fixed::<1>(), ());
    let setup = plan.try_config().expect("client config");
    Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
        let port = plan.try_build(core.driver().storage()).expect("port");
        let link = port
            .machine_in(domain::Local::new(&state), core.driver(), First::key(seed))
            .expect("machine");
        let peer = PROPAGATE
            .run(core, link, scenario::TIMEOUT, |app| {
                let mut io = app.drive((), port.connect(addr))?.ok().expect("connect");
                let peer = listener
                    .accept_for(scenario::TIMEOUT)
                    .expect("accept")
                    .expect("peer");
                peer.set_nodelay(true).expect("nodelay");
                peer.read_wait(Some(scenario::TIMEOUT))
                    .expect("read timeout");
                peer.write_wait(Some(scenario::TIMEOUT))
                    .expect("write timeout");
                peer.write_all(b"p").expect("prefix");
                app.reach(&state.received.handle(), 1);
                peer.write_all(b"r").expect("registration");
                app.reach(&state.rejected.handle(), 1);
                let prefix = app.drive((), io.read())?.ok().flatten().expect("prefix");
                assert_eq!(prefix.as_ref(), b"p");
                drop(prefix);
                assert!(matches!(
                    app.drive((), io.read())?,
                    Err(Read::Local(Local::Receive(ParkError::Register(
                        entry::Error::Index(Bounds { index, capacity })
                    )))) if index.get() == 1 && capacity == Capacity::fixed::<1>().bounded()
                ));
                assert!(matches!(app.drive((), io.read())?, Ok(None)));
                Ok::<_, drive::Error>(peer)
            })
            .expect("quiescence")
            .expect("progress");
        assert_eq!(peer.read(&mut [0]).expect("closed peer"), 0);
    });
    assert_eq!(
        state.released.handle().hits(),
        0,
        "no committed reservation"
    );
    assert!(state.cancelled.get().is_none_or(|slot| slot == 0));
}

#[test]
fn reports_send_failure() {
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let addr = listener.local_addr().expect("address");
    let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    let setup = plan.try_config().expect("client config");
    Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
        let port = plan.try_build(core.driver().storage()).expect("port");
        let link = port
            .machine(core.driver(), First::key(seed))
            .expect("machine");
        PROPAGATE
            .run(core, link, scenario::TIMEOUT, |app| {
                let mut io = app.drive((), port.connect(addr))?.ok().expect("connect");
                let peer = listener
                    .accept_for(scenario::TIMEOUT)
                    .expect("accept")
                    .expect("peer");
                peer.shutdown(Shutdown::Write).expect("receive EOF");
                assert!(matches!(app.drive((), io.read())?, Ok(None)));
                Backend::reset::<peer::Error>(&peer).expect("reset on close");
                drop(peer);
                assert!(matches!(
                    app.drive((), io.write_all(b"x"))?,
                    Err(Write::ConnectionFailed { payload: None })
                ));
                assert!(matches!(
                    app.drive((), io.read())?,
                    Err(Read::Edge(Edge::Transmit(Transmit::Send(conn::Transmit::Io(
                        SendFailure::Queued(error)
                    ))))) if error.is_pipe() || error.is_reset()
                ));
                assert!(matches!(app.drive((), io.read())?, Ok(None)));
                Ok::<_, drive::Error>(())
            })
            .expect("client teardown")
            .expect("progress");
    });
}

#[test]
fn keeps_unread_error() {
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 9));
    let plan = Plan::<Tcp, open::Wire>::new(Capacity::fixed::<1>(), ());
    let setup = plan.try_config().expect("client config");
    Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
        let port = plan.try_build(core.driver().storage()).expect("port");
        let link = port
            .machine(core.driver(), First::key(seed))
            .expect("machine");
        let (first, second) = PROPAGATE
            .run(core, link, scenario::TIMEOUT, |app| {
                app.drive(
                    (),
                    open::Reuse {
                        first: Task::new(port.connect(addr)),
                        second: Task::new(port.connect(addr)),
                        phase: open::Phase::Start,
                    },
                )
            })
            .ok()
            .expect("client teardown")
            .expect("progress")
            .ok()
            .expect("exact open outcomes");
        assert!(matches!(
            first,
            ConnectError::Open(Failure::Wire(error))
                if error.cause().0 == "permanent fiber wire open failure"
        ));
        assert!(matches!(
            second,
            ConnectError::Mailbox(mailbox::Error::Queue(Vacancy::Full))
        ));
    });
}

#[test]
fn reuses_after_late_error() {
    let state = Rc::new(late::State::default());
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
    let addr = listener.local_addr().expect("address");
    let plan = Plan::<Tcp, late::Wire>::new(Capacity::fixed::<1>(), ());
    let setup = plan.try_config().expect("client config");
    Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
        let port = plan.try_build(core.driver().storage()).expect("port");
        let link = port
            .machine_in(
                domain::Local::new(Rc::clone(&state)),
                core.driver(),
                First::key(seed),
            )
            .expect("machine");
        PROPAGATE
            .run(core, link, scenario::TIMEOUT, |app| {
                let io = app.drive((), port.connect(addr))?.ok().expect("connect");
                let first = listener.accept_for(GUARD).expect("accept").expect("peer");
                drop(io);
                app.reach(&state.retired, 1);
                first.nonblock(true);
                let eof = turn::TEST
                    .try_run(
                        app,
                        PollFn::new(|context| match first.read(&mut [0]) {
                            Err(peer::Error::Syscall(error))
                                if error.is_block() || error.is_intr() =>
                            {
                                context.wake();
                                Poll::Pending
                            }
                            result => Poll::Ready(result),
                        }),
                    )
                    .expect("first close progress")
                    .expect("first EOF");
                assert_eq!(eof, 0);
                let opened = app.drive((), port.connect(addr))?;
                assert!(opened.is_ok(), "reused connection");
                let _next = listener
                    .accept_for(GUARD)
                    .expect("second accept")
                    .expect("second peer");
                assert!(state.done.get(), "late failure precedes lane reuse");
                Ok::<_, drive::Error>(())
            })
            .expect("client teardown")
            .expect("progress");
    });
}

#[test]
fn reports_failure_once() {
    for (plain, expected) in [
        (true, Error::Protocol(CAUSE)),
        (false, Error::Truncated(CAUSE)),
    ] {
        TcpScript::with(
            move |peer| {
                if plain {
                    peer.write_all(b"x").expect("plain input");
                } else {
                    peer.shutdown(Shutdown::Both).expect("peer EOF");
                }
            },
            |server| {
                let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
                let setup = plan.try_config().expect("client config");
                Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
                    let port = plan.try_build(core.driver().storage()).expect("port");
                    let link = port.machine(core.driver(), First::key(seed)).expect("machine");
                    PROPAGATE
                        .run(core, link, scenario::TIMEOUT, |app| {
                            let mut io = app.drive((), port.connect(server.addr()))?.ok().expect("connect");
                            if plain {
                                let mut lease = app.drive((), io.read())?.ok().flatten().expect("prefix");
                                let mut bytes = Vec::new();
                                lease.try_copy_to(&mut bytes, usize::MAX).expect("consume");
                                assert_eq!(bytes, b"x");
                            }
                            assert!(matches!(app.drive((), io.read())?,
                                Err(Read::Edge(Edge::Wire(error))) if error.causes() == (&expected, None)
                            ));
                            assert!(matches!(app.drive((), io.read())?, Ok(None)));
                            Ok::<_, drive::Error>(())
                        })
                        .expect("client teardown")
                        .expect("progress");
                    server.finish().expect("peer completion");
                });
            },
        )
        .expect("reply server");
    }
}

#[test]
fn retains_both_failures() {
    let seen = Gate::new();
    TcpScript::with(
        |stream| {
            let data = vec![b'p'; TERMINAL_AFTER_BUFFER_CAP];
            stream.write_all(&data).expect("capacity payload");
        },
        |server| {
            let plan = Plan::<Tcp, Wire<State>>::new(Capacity::fixed::<1>(), ())
                .with_receive(read::Config {
                    slots: NonZero::new(256).expect("slots"),
                    chunks: NonZero::new(256).expect("chunks"),
                    bytes: NonZero::new(BUFFER_CAP as u32).expect("bytes"),
                })
                .expect("receive plan");
            let setup = plan.try_config().expect("client config");
            Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
                let port = plan.try_build(core.driver().storage()).expect("port");
                let source = Context::<State> {
                    cause: CAUSE,
                    binding: seen.clone(),
                };
                let link = port
                    .machine_in(domain::Local::new(source), core.driver(), First::key(seed))
                    .expect("machine");
                PROPAGATE
                    .run(core, link, scenario::TIMEOUT, |app| {
                        let mut io = app
                            .drive((), port.connect(server.addr()))?
                            .ok()
                            .expect("connect");
                        app.reach(&seen, 1);
                        let mut bytes = 0;
                        let error = loop {
                            match app.drive((), io.read())? {
                                Ok(lease) => bytes += lease.expect("premature EOF").remaining(),
                                Err(error) => break error,
                            }
                        };
                        let closed = app.drive((), io.read())?;
                        assert!(bytes <= BUFFER_CAP);
                        assert!(matches!(error,
                            Read::LocalThenEdge {
                                local: Local::BufferedBytesTooLarge { actual, maximum },
                                edge: Edge::Wire(error),
                            } if actual.get() == TERMINAL_AFTER_BUFFER_CAP as u64
                                && maximum.get() == BUFFER_CAP as u64
                                && matches!(error.causes(), (Error::Protocol(CAUSE), None))
                        ));
                        assert!(matches!(closed, Ok(None)));
                        Ok::<_, drive::Error>(())
                    })
                    .expect("client teardown")
                    .expect("progress");
                server.finish().expect("peer completion");
            });
        },
    )
    .expect("capacity server");
}

#[test]
fn submits_before_error() {
    TcpScript::with(
        |peer| {
            peer.shutdown(Shutdown::Write).expect("half close");
            let mut req = [0; 1];
            peer.read_exact(&mut req).expect("submitted byte");
            assert_eq!(&req, b"x");
        },
        |server| {
            let plan = Plan::<Tcp, send::Wire>::new(Capacity::fixed::<1>(), ());
            let setup = plan.try_config().expect("client config");
            Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
                let port = plan.try_build(core.driver().storage()).expect("port");
                let link = port
                    .machine(core.driver(), First::key(seed))
                    .expect("machine");
                PROPAGATE
                    .run(core, link, scenario::TIMEOUT, |app| {
                        let mut io = app
                            .drive((), port.connect(server.addr()))?
                            .ok()
                            .expect("connect");
                        assert!(matches!(app.drive((), io.read())?, Ok(None)));
                        assert!(matches!(
                            app.drive((), io.write_all(b"x"))?,
                            Err(Write::ConnectionFailed { payload: None })
                        ));
                        assert!(matches!(app.drive((), io.read())?,
                            Err(Read::Edge(Edge::Wire(error)))
                                if matches!(error.causes(), (Error::Protocol(CAUSE), None))
                        ));
                        assert!(matches!(app.drive((), io.read())?, Ok(None)));
                        for expected in [b"first".as_slice(), b"second"] {
                            assert!(matches!(
                                app.drive((), io.write_all(expected))?,
                                Err(Write::ConnectionClosed { payload: Some(payload) })
                                    if payload.as_ref() == expected
                            ));
                        }
                        Ok::<_, drive::Error>(())
                    })
                    .expect("client teardown")
                    .expect("progress");
                server.finish().expect("peer completion");
            });
        },
    )
    .expect("send failure server");
}
