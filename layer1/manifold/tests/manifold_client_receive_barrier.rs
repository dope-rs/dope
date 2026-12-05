use dope_core::dope_sys::io::reactor::complete::flags::Flow;
use dope_core::executor::Build as _;
use dope_core::{driver::life::creation, executor::session::Session};
use std::convert::Infallible;
pub mod common;

use std::{
    cell::Cell,
    net::{Ipv4Addr, Shutdown},
    num::NonZero,
    ptr,
    rc::Rc,
    task::Poll,
    time::Duration,
};

use dope_core::driver::route::{Id, KeyTag};
use dope_core::executor::task::PollFn;

use dope_manifold::network::wire;
use dope_manifold::network::wire::domain::Local;
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_manifold::network::wire::{failure, receive};
use dope_manifold::{
    app::env::Bundle,
    client::session::{self, ingress},
    network::client::topology::plan,
    service::{Endpoint, Revision, Snapshot, bindings::failures, health::Domain, sync},
    timing::Balanced,
};
use dope_net::tcp::Tcp;
use dope_runtime::random;
use dope_test::harness::Executor;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{self, Progress as _},
    },
    reclaim::Reports,
};

use crate::common::{
    manifold::client::{
        Configure as _, Report,
        switch::{
            barrier::{Barrier, Bytes, Gates, Mode},
            decode::Decode,
            retry::{Retry, Stages},
            terminal::{clean::Clean, queued},
        },
    },
    manifold::root::Until,
};

#[test]
fn owner_survives_barrier() {
    for (behavior, bytes, staged) in [
        (Mode::Duplex, b"RAW".as_slice(), false),
        (Mode::Duplex, b"".as_slice(), false),
        (Mode::Yield, b"RAW".as_slice(), false),
        (Mode::Blocked, b"RAW".as_slice(), false),
        (Mode::Yield, b"".as_slice(), false),
        (Mode::Blocked, b"".as_slice(), false),
        (Mode::Yield, b"RAW".as_slice(), true),
    ] {
        let listener = peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
        let address = listener.local_addr().expect("listener address");
        let mut stream = None;
        let plan = (plan::Plan::<KeyTag<0>, 1>::new(
            1,
            plan::Spec::new(Duration::from_millis(10), Duration::from_millis(100))
                .expect("valid retry bounds"),
        ))
        .expect("connector capacity");
        let config = (plan.configured()).expect("configure executor");
        let mut reclaim1 = Reports::<_>::new(config, [Id::fixed::<0>()]);

        Executor((), config).run(&mut reclaim1, |runtime| {
            let mode = Rc::new(Cell::new(Some(false)));
            let target = Rc::new(Cell::new(None));
            let bytes = Bytes {
                suffix: Rc::new(Cell::new(ptr::null())),
                raw: Rc::new(Cell::new(Vec::new())),
                expected: bytes,
            };
            let head = signals::Gate::new();
            let duplex = signals::Gate::new();
            let held = signals::Gate::new();
            let retired = signals::Gate::new();
            let prefix = signals::Gate::new();
            let growth = signals::Gate::new();
            let settled = Rc::new(Cell::new(0));
            let input = Rc::new(Cell::new([None, None]));
            let receipts = Rc::new(Trace::new());
            let audit = Rc::new(Report::default());
            let app = audit.case(Barrier {

                decode: Decode {
                    prefix: prefix.clone(),
                    growth: growth.clone(),
                    attempts: NonZero::<usize>::MIN.saturating_add(1),
                },
                attempt: Cell::new(None),
                mode: mode.clone(),
                bytes: bytes.clone(),
                gates: Gates {
                    target: target.clone(),
                    settlements: settled.clone(),
                    input: input.clone(),
                    receipts: receipts.clone(),
                    head: head.clone(),
                    duplex: duplex.clone(),
                    quarantine: held.clone(),
                    retired: retired.clone(),
                },
                behavior,
                pending: false,
            });
            let source = Snapshot::from_one(Revision::new(1), Endpoint::new(address, address));
            let backoff = random::HashState::new(runtime.driver(), Domain::DEFAULT);
            let setup = app;
            {
                let host = plan.bind(wire::Identity, backoff).prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, wire::Identity, Balanced>, 1>(
ingress::Plan::none(),
failures::Root,
setup,
source,
runtime.driver(),
).expect("create transition connector");

                let result = Session::run_for(runtime, host, Duration::from_secs(2), |running| {
                    running
                        .drive_on(GUARD, Until(|| target.get().is_some()))
                        .expect("native connection");
                    let stream = stream.insert(
                        listener
                            .accept_for(GUARD)
                            .expect("accept")
                            .expect("connected peer"),
                    );
                    stream.set_nodelay(true).expect("peer nodelay");
                    stream.read_wait(Some(GUARD)).expect("read deadline");
                    stream.write_wait(Some(GUARD)).expect("write deadline");
                    if staged {
                        stream.write_all(b"Q").expect("write retained prefix");
                        fibers::TEST
                            .try_wait(&mut *running, &prefix, 1)
                            .expect("progress");
                        assert_eq!(input.get()[0], Some(session::Input::Partial));
                    }
                    stream
                        .write_all(if staged {
                            b"QRAW"
                        } else if bytes.expected.is_empty() {
                            b"H"
                        } else {
                            b"HRAW"
                        })
                        .expect("write head and raw suffix");
                    if bytes.expected.is_empty() && matches!(behavior, Mode::Duplex) {
                        stream
                            .shutdown(Shutdown::Write)
                            .expect("native EOF after head");
                    }
                    if matches!(behavior, Mode::Blocked) {
                        fibers::TEST
                            .try_wait(&mut *running, &held, 1)
                            .expect("progress");
                        assert_eq!(head.hits(), 0);
                        assert_eq!(settled.get(), 0);
                        assert_eq!(
                            Rc::strong_count(&settled),
                            3,
                            "pending owns the settlement counter"
                        );
                        target.get().expect("generation readiness target").wake();
                    }
                    fibers::TEST
                        .try_wait(&mut *running, &head, 1)
                        .expect("progress");
                    assert_eq!(
                        Rc::strong_count(&settled),
                        2,
                        "settlement releases its owner"
                    );
                    assert!(
                        bytes.snapshot().is_empty(),
                        "barrier must retain the suffix"
                    );
                    match behavior {
                        Mode::Duplex => {
                            if bytes.expected.is_empty() {
                                fibers::TEST
                                    .try_pause(&mut *running, Duration::from_millis(10))
                                    .expect("settle native EOF while paused");
                                assert_eq!(retired.hits(), 0, "empty pause retains EOF");
                            }
                            mode.set(Some(true));
                            let target = (target.get()).expect("generation readiness target");
                            target.wake();
                            let gate = if bytes.expected.is_empty() {
                                &retired
                            } else {
                                &duplex
                            };
                            let progress = fibers::TEST.try_wait(&mut *running, gate, 1);
                            assert!(
                                progress.is_ok(),
                                "{behavior:?} {:?} staged={staged}: {progress:?}; audit={:?}",
                                bytes.expected,
                                audit.values()
                            );
                            assert_eq!(bytes.snapshot().as_slice(), bytes.expected);
                        }
                        Mode::Yield | Mode::Blocked => {
                            let progress = fibers::TEST.try_wait(&mut *running, &retired, 1);
                            assert!(
                                progress.is_ok(),
                                "{behavior:?} {:?} staged={staged}: {progress:?}; audit={:?}",
                                bytes.expected,
                                audit.values()
                            );
                            assert_eq!(duplex.hits(), 0);
                        }
                    }
                });
                assert!(result.is_ok(), "application teardown");
                assert!(matches!(audit.values(),
                    Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
                ));
                assert_eq!(
                    input.get()[1],
                    Some(match behavior {
                        Mode::Duplex | Mode::Yield => session::Input::Yield,
                        Mode::Blocked => session::Input::Blocked,
                    })
                );
                match behavior {
                    Mode::Duplex => assert_eq!(bytes.snapshot().as_slice(), bytes.expected),
                    Mode::Yield | Mode::Blocked => assert_eq!(retired.hits(), 1),
                }
                assert_eq!(prefix.hits(), u32::from(staged));
                assert_eq!(growth.hits(), u32::from(staged));
                if staged {
                    assert_eq!(
                        &*receipts.values().expect("source receipts"),
                        &[(0, false), (1, true)]
                    );
                }
            }
        }, |native| native.expect("native lifecycle"));
        assert!(matches!(reclaim1.events(), Ok([])), "{reclaim1:?}");

        assert_eq!(
            stream
                .expect("connected peer")
                .read(&mut [0])
                .expect("transition EOF"),
            0
        );
    }
}

#[test]
fn same_owner_retries() {
    run::<wire::Identity>(NonZero::<usize>::MIN, false, None, None, false, |native| {
        native.expect("native lifecycle")
    });
}

#[test]
fn close_discards_retry() {
    run::<wire::Identity>(
        NonZero::<usize>::MIN,
        false,
        Some(signals::Gate::new()),
        None,
        true,
        |native| native.expect("native lifecycle"),
    );
}

#[test]
fn yield_precedes_receive() {
    run::<wire::Identity>(
        NonZero::<usize>::MIN.saturating_add(99_999),
        false,
        None,
        None,
        false,
        |native| native.expect("native lifecycle"),
    );
}

#[test]
fn empty_rebind_progress() {
    run::<wire::Identity>(NonZero::<usize>::MIN, true, None, None, false, |native| {
        native.expect("native lifecycle")
    });
}

#[test]
fn eof_waits_for_input() {
    run::<Clean<true>>(
        NonZero::<usize>::MIN,
        false,
        Some(signals::Gate::new()),
        None,
        false,
        |native| native.expect("native lifecycle"),
    );
}

#[test]
fn queued_error_follows_eof() {
    use dope_manifold::client::close;
    use dope_test::harness::observe::Trace;

    let terminal = Rc::new(queued::State {
        error: dope_core::Errno::try_from(libc::ECONNRESET).expect("receive reset errno"),
        queued: signals::Gate::new(),
        cancelled_flow: Cell::new(None),
        events: Trace::new(),
    });
    run::<Clean<true>>(
        NonZero::<usize>::MIN,
        false,
        Some(signals::Gate::new()),
        Some(Rc::clone(&terminal)),
        false,
        |native| native.expect("native lifecycle"),
    );
    assert_eq!(terminal.queued.hits(), 1);
    assert_eq!(terminal.cancelled_flow.get(), Some(Flow::Last));
    assert_eq!(
        &*terminal.events.values().expect("terminal delivery order"),
        &[
            queued::Event::Input,
            queued::Event::Eof,
            queued::Event::Failed(terminal.error),
            queued::Event::Closed(close::Reason::Transport),
        ],
    );
}

fn run<W>(
    count: NonZero<usize>,
    prefix: bool,
    retired: Option<signals::Gate>,
    terminal: Option<Rc<queued::State>>,
    closing: bool,
    finish: impl for<'error> FnOnce(Result<(), creation::Cause<'error, &'error Infallible>>),
) where
    W: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never> + 'static,
    W::Receive: receive::Policy<W, Credit = Disabled>,
    for<'d> W::Runtime<'d, 'd, KeyTag<0>>: Default,
{
    let want = (NonZero::<u32>::try_from(count)).expect("input count must fit the completion gate");
    let attempts = (count.checked_add(1)).expect("input count must leave room for its first retry");

    let listener = peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let address = listener.local_addr().expect("listener address");
    let mut stream = None;
    let plan = (plan::Plan::<KeyTag<0>, 1>::new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_millis(100))
            .expect("valid retry bounds"),
    ))
    .expect("connector capacity");
    let config = (plan.configured()).expect("configure executor");
    let mut reclaim1 = Reports::<_>::new(config, [Id::fixed::<0>()]);

    ().run(
        config,
        (),
        (),
        &mut reclaim1,
        |(), _, runtime| {
            let target = Rc::new(Cell::new(None));
            let suffix = Rc::new(Cell::new(ptr::null()));
            let tries = Rc::new(Cell::new(0));
            let released = Rc::new(Cell::new(false));
            let blocked = signals::Gate::new();
            let commit = signals::Gate::new();
            let cleared = signals::Gate::new();
            let partial = signals::Gate::new();
            let growth = signals::Gate::new();
            let input = Rc::new(Cell::new(None));
            let audit = Rc::new(Report::default());
            let app = audit.case(Retry {
                decode: Decode {
                    attempts,
                    prefix: partial.clone(),
                    growth: growth.clone(),
                },
                target: target.clone(),
                suffix,
                tries: tries.clone(),
                released: released.clone(),
                closing,
                stages: Stages {
                    input: input.clone(),
                    blocked: blocked.clone(),
                    commit: commit.clone(),
                    cleared: cleared.clone(),
                    retired: retired.clone(),
                    terminal: terminal.clone(),
                },
            });
            let source = Snapshot::from_one(Revision::new(1), Endpoint::new(address, address));
            let backoff = random::HashState::new(runtime.driver(), Domain::DEFAULT);
            let setup = app;
            {
                let host = plan
                    .bind(Local::new(Default::default()), backoff)
                    .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, W, Balanced>, 1>(
                        ingress::Plan::none(),
                        failures::Root,
                        setup,
                        source,
                        runtime.driver(),
                    )
                    .expect("create causal connector");

                let host = queued::Host {
                    inner: host,
                    state: terminal.clone(),
                    renewal: None,
                    pending: None,
                };
                let result = Session::run_for(runtime, host, Duration::from_secs(2), |running| {
                    running
                        .drive_on(GUARD, Until(|| target.get().is_some()))
                        .expect("native connection");
                    let stream = stream.insert(
                        listener
                            .accept_for(GUARD)
                            .expect("accept")
                            .expect("connected peer"),
                    );
                    stream.set_nodelay(true).expect("peer nodelay");
                    stream.read_wait(Some(GUARD)).expect("read deadline");
                    stream.write_wait(Some(GUARD)).expect("write deadline");
                    if prefix {
                        stream.write_all(b"P").expect("write partial prefix");
                        fibers::TEST
                            .try_wait(&mut *running, &partial, 1)
                            .expect("progress");
                        assert_eq!(growth.hits(), 1);
                        assert_eq!(input.get(), Some(session::Input::Empty));
                    }
                    let frames = vec![b'H'; count.get()];
                    let sent = stream.write(&frames).expect("write causal frames");
                    assert_ne!(sent, 0, "causal input");
                    fibers::TEST
                        .try_wait(&mut *running, &blocked, 1)
                        .expect("progress");
                    if closing {
                        let retired = retired.as_ref().expect("retirement gate");
                        fibers::TEST
                            .try_wait(&mut *running, retired, 1)
                            .expect("progress");
                        assert_eq!(retired.hits(), 1);
                        assert_eq!(cleared.hits(), 1);
                        assert_eq!(commit.hits(), 0);
                        return;
                    }
                    assert_eq!(input.get(), Some(session::Input::Blocked));
                    if let Some(terminal) = &terminal {
                        fibers::TEST
                            .try_wait(&mut *running, &terminal.queued, 1)
                            .expect("progress");
                        assert!(
                            terminal
                                .events
                                .values()
                                .expect("held EOF observations")
                                .is_empty()
                        );
                    }
                    assert_eq!(tries.get(), 1);
                    assert_eq!(commit.hits(), 0);
                    if let Some(retired) = &retired {
                        assert_eq!(retired.hits(), 0);
                    }
                    let target = (target.get()).expect("generation readiness target");
                    released.set(true);
                    target.wake();
                    let mut rest = &frames[sent..];
                    if !rest.is_empty() {
                        stream.nonblock(true);
                        fibers::TEST
                            .try_run(
                                &mut *running,
                                PollFn::new(|context| {
                                    match stream.write(rest) {
                                        Ok(0) => {
                                            return Poll::Ready(Err(peer::Error::WriteZero));
                                        }
                                        Ok(count) => rest = &rest[count..],
                                        Err(peer::Error::Syscall(error))
                                            if error.is_block() || error.is_intr() => {}
                                        Err(error) => return Poll::Ready(Err(error)),
                                    }
                                    if rest.is_empty() {
                                        Poll::Ready(Ok(()))
                                    } else {
                                        context.wake();
                                        Poll::Pending
                                    }
                                }),
                            )
                            .expect("drive causal suffix")
                            .expect("write causal suffix");
                        stream.nonblock(false);
                    }
                    fibers::TEST
                        .try_wait(&mut *running, &commit, want.get())
                        .expect("progress");
                    assert_eq!(tries.get(), attempts.get());
                    if terminal.is_none() {
                        assert_eq!(input.get(), Some(session::Input::Empty));
                    }
                    if let Some(retired) = &retired {
                        fibers::TEST
                            .try_wait(&mut *running, retired, 1)
                            .expect("progress");
                    }
                });
                assert!(result.is_ok(), "application teardown");
                assert!(matches!(audit.values(),
                    Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
                ));
                assert_eq!(tries.get(), if closing { 1 } else { attempts.get() });
                assert_eq!(partial.hits(), u32::from(prefix));
                assert_eq!(growth.hits(), u32::from(prefix));
            }
        },
        finish,
    );
    assert!(matches!(reclaim1.events(), Ok([])), "{reclaim1:?}");

    assert_eq!(
        stream
            .expect("connected peer")
            .read(&mut [0])
            .expect("causal EOF"),
        0
    );
}
