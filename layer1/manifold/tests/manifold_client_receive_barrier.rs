use dope_core::executor::root::Runner as _;
use dope_core::executor::session::PROPAGATE;
pub mod common;
use dope_test::turn::Reach as _;

use std::{cell::Cell, net::Shutdown, num::NonZero, ptr, rc::Rc, time::Duration};

use dope_core::driver::route::{Id, KeyTag};

use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_manifold::network::wire::{failure, receive};
use dope_manifold::{
    app::env::Bundle,
    client::{close, session},
    timing::Balanced,
};
use dope_net::tcp::Tcp;
use dope_test::harness::Executor;
use dope_test::{
    harness::{
        GUARD,
        signals::{self, Progress as _},
    },
    turn,
};

use crate::common::{
    manifold::client::{
        Report,
        switch::{
            barrier::{Barrier, Gates, Mode},
            decode::Decode,
            retry::{Retry, Stages, Suffix},
            terminal::{clean::Clean, queued},
        },
    },
    manifold::root::Until,
    scenario::case::Connector,
};

type Env<W> = Bundle<Tcp, W, Balanced>;

#[test]
fn owner_survives_barrier() {
    for (behavior, expected, staged) in [
        (Mode::Duplex, b"RAW".as_slice(), false),
        (Mode::Duplex, b"".as_slice(), false),
        (Mode::Yield, b"RAW".as_slice(), false),
        (Mode::Blocked, b"RAW".as_slice(), false),
        (Mode::Yield, b"".as_slice(), false),
        (Mode::Blocked, b"".as_slice(), false),
        (Mode::Yield, b"RAW".as_slice(), true),
    ] {
        let (listener, setup) = Barrier::try_listen().expect("bind peer");
        let mut stream = None;
        let (config, plan, peers) = setup
            .prepare::<KeyTag<0>, Env<wire::Identity>>()
            .expect("connector capacity");
        Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
            let gates = Rc::new(Gates {
                mode: Cell::new(Some(false)),
                ..Gates::default()
            });
            let prefix = signals::Gate::new();
            let growth = signals::Gate::new();
            let settled = Rc::new(Cell::new(0));
            let audit = Rc::new(Report::default());
            let app = audit.case(Barrier {
                decode: Decode {
                    prefix: prefix.clone(),
                    growth: growth.clone(),
                    attempts: NonZero::<usize>::MIN.saturating_add(1),
                },
                attempt: Cell::new(None),
                suffix: ptr::null(),
                expected,
                settlements: Rc::clone(&settled),
                gates: Rc::clone(&gates),
                behavior,
                pending: false,
            });
            let host = Connector::build::<_, _, Env<wire::Identity>>(
                plan,
                peers,
                app,
                runtime.driver(),
                common::route(seed),
                domains,
            )
            .expect("create transition connector");
            PROPAGATE
                .run(runtime, host, Duration::from_secs(2), |running| {
                    let target = &gates.output.target;
                    running
                        .run_turns(GUARD, Until(|| target.get().is_some()))
                        .expect("native connection");
                    let stream =
                        stream.insert(Barrier::try_accept(&listener).expect("connected peer"));
                    if staged {
                        stream.write_all(b"Q").expect("write retained prefix");
                        running.reach(&prefix, 1);
                        assert_eq!(gates.output.input.get()[0], Some(session::Input::Partial));
                    }
                    stream
                        .write_all(if staged {
                            b"QRAW"
                        } else if expected.is_empty() {
                            b"H"
                        } else {
                            b"HRAW"
                        })
                        .expect("write head and raw suffix");
                    if expected.is_empty() && matches!(behavior, Mode::Duplex) {
                        stream
                            .shutdown(Shutdown::Write)
                            .expect("native EOF after head");
                    }
                    if matches!(behavior, Mode::Blocked) {
                        running.reach(&gates.quarantine, 1);
                        assert_eq!(gates.head.hits(), 0);
                        assert_eq!(settled.get(), 0);
                        assert_eq!(
                            Rc::strong_count(&settled),
                            3,
                            "pending owns the settlement counter"
                        );
                        target.get().expect("generation readiness target").wake();
                    }
                    running.reach(&gates.head, 1);
                    assert_eq!(
                        Rc::strong_count(&settled),
                        2,
                        "settlement releases its owner"
                    );
                    assert!(
                        gates.raw.borrow().is_empty(),
                        "barrier must retain the suffix"
                    );
                    let gate = match behavior {
                        Mode::Duplex => {
                            if expected.is_empty() {
                                turn::TEST
                                    .try_pause(&mut *running, Duration::from_millis(10))
                                    .expect("settle native EOF while paused");
                                assert_eq!(gates.retired.hits(), 0, "empty pause retains EOF");
                            }
                            gates.mode.set(Some(true));
                            target.get().expect("generation readiness target").wake();
                            if expected.is_empty() {
                                &gates.retired
                            } else {
                                &gates.duplex
                            }
                        }
                        Mode::Yield | Mode::Blocked => &gates.retired,
                    };
                    let progress = turn::TEST.try_wait(&mut *running, gate, 1);
                    assert!(
                        progress.is_ok(),
                        "{behavior:?} {expected:?} staged={staged}: {progress:?}; audit={:?}",
                        audit.values()
                    );
                    match behavior {
                        Mode::Duplex => assert_eq!(gates.raw.borrow().as_slice(), expected),
                        Mode::Yield | Mode::Blocked => assert_eq!(gates.duplex.hits(), 0),
                    }
                })
                .expect("application teardown");
            audit.assert_idle();
            assert_eq!(
                gates.output.input.get()[1],
                Some(match behavior {
                    Mode::Duplex | Mode::Yield => session::Input::Yield,
                    Mode::Blocked => session::Input::Blocked,
                })
            );
            match behavior {
                Mode::Duplex => assert_eq!(gates.raw.borrow().as_slice(), expected),
                Mode::Yield | Mode::Blocked => assert_eq!(gates.retired.hits(), 1),
            }
            assert_eq!(prefix.hits(), u32::from(staged));
            assert_eq!(growth.hits(), u32::from(staged));
            if staged {
                assert_eq!(
                    &*gates.receipts.values().expect("source receipts"),
                    &[(0, false), (1, true)]
                );
            }
        });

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
fn retry_input() {
    let one = NonZero::<usize>::MIN;
    for (count, prefix, closing) in [
        (one, false, false),
        (one, false, true),
        (one.saturating_add(99_999), false, false),
        (one, true, false),
    ] {
        let retired = closing.then(signals::Gate::new);
        run::<wire::Identity>(count, prefix, closing, retired, None);
    }
}

#[test]
fn retry_eof() {
    let terminal = queued::State::try_reset().expect("receive reset");
    for fault in [None, Some(Rc::clone(&terminal))] {
        let retired = Some(signals::Gate::new());
        run::<Clean<true>>(NonZero::<usize>::MIN, false, false, retired, fault);
    }
    terminal.assert_reset();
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
    closing: bool,
    retired: Option<signals::Gate>,
    terminal: Option<Rc<queued::State>>,
) where
    W: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never> + 'static,
    W::Receive: receive::Policy<W, Credit = Disabled>,
    for<'d> W::Runtime<'d, 'd, KeyTag<0>>: Default,
{
    let want = NonZero::<u32>::try_from(count).expect("input count must fit the completion gate");
    let attempts = count.checked_add(1).expect("input count plus first retry");
    let (listener, setup) = Barrier::try_listen().expect("bind peer");
    let mut stream = None;
    let (config, plan, peers) = setup
        .prepare::<KeyTag<0>, Env<W>>()
        .expect("connector capacity");
    Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
        let stages = Rc::new(Stages {
            retired,
            terminal,
            ..Stages::default()
        });
        let partial = signals::Gate::new();
        let growth = signals::Gate::new();
        let audit = Rc::new(Report::default());
        let app = audit.case(Retry {
            decode: Decode {
                attempts,
                prefix: partial.clone(),
                growth: growth.clone(),
            },
            suffix: ptr::null(),
            closing,
            stages: Rc::clone(&stages),
        });
        let host = Connector::build::<_, _, Env<W>>(
            plan,
            peers,
            app,
            runtime.driver(),
            common::route(seed),
            domains,
        )
        .expect("create causal connector");
        let host = queued::Host::install(host, stages.terminal.clone(), None);
        PROPAGATE
            .run(runtime, host, Duration::from_secs(2), |running| {
                let target = &stages.output.target;
                running
                    .run_turns(GUARD, Until(|| target.get().is_some()))
                    .expect("native connection");
                let stream = stream.insert(Barrier::try_accept(&listener).expect("connected peer"));
                if prefix {
                    stream.write_all(b"P").expect("write partial prefix");
                    running.reach(&partial, 1);
                    assert_eq!(growth.hits(), 1);
                    assert_eq!(stages.output.input.get(), Some(session::Input::Empty));
                }
                let frames = vec![b'H'; count.get()];
                let sent = stream.write(&frames).expect("write causal frames");
                assert_ne!(sent, 0, "causal input");
                running.reach(&stages.blocked, 1);
                if closing {
                    let retired = stages.retired.as_ref().expect("retirement gate");
                    running.reach(retired, 1);
                    assert_eq!(retired.hits(), 1);
                    assert_eq!(stages.cleared.hits(), 1);
                    assert_eq!(stages.commit.hits(), 0);
                    return;
                }
                assert_eq!(stages.output.input.get(), Some(session::Input::Blocked));
                if let Some(terminal) = &stages.terminal {
                    running.reach(&terminal.queued, 1);
                    let events = terminal.events.values().expect("held EOF observations");
                    assert!(events.is_empty());
                }
                assert_eq!(stages.tries.get(), 1);
                assert_eq!(stages.commit.hits(), 0);
                if let Some(retired) = &stages.retired {
                    assert_eq!(retired.hits(), 0);
                }
                stages.released.set(true);
                target.get().expect("generation readiness target").wake();
                let rest = &frames[sent..];
                if !rest.is_empty() {
                    stream.nonblock(true);
                    running
                        .run_turns(GUARD, Suffix { stream, rest })
                        .expect("drive causal suffix")
                        .expect("write causal suffix");
                    stream.nonblock(false);
                }
                running.reach(&stages.commit, want.get());
                assert_eq!(stages.tries.get(), attempts.get());
                if stages.terminal.is_none() {
                    assert_eq!(stages.output.input.get(), Some(session::Input::Empty));
                }
                if let Some(retired) = &stages.retired {
                    running.reach(retired, 1);
                }
            })
            .expect("application teardown");
        audit.assert_idle();
        assert_eq!(stages.tries.get(), if closing { 1 } else { attempts.get() });
        assert_eq!(partial.hits(), u32::from(prefix));
        assert_eq!(growth.hits(), u32::from(prefix));
    });

    assert_eq!(
        stream
            .expect("connected peer")
            .read(&mut [0])
            .expect("causal EOF"),
        0
    );
}
