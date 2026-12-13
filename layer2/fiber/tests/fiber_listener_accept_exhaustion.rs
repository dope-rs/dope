use crate::common::poll::Probe as _;
use dope_fiber::session::Drive as _;
use std::{cell::Cell, num::NonZero, pin::pin};

use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{Id, KeyTag, indices::SlotIndex};
use dope::core::driver::{schedule::ready::node::owner, settings::claim::Needs};
use dope::core::executor::{root::Runner as _, session::PROPAGATE};
use dope::core::io::socket;
use dope::core::io::socket::option::Switch;
use dope::manifold::network::listener::{Domain, Watch};
use dope::manifold::network::wire::Identity;
use dope::manifold::timing::Balanced;
use dope::net::tcp::{StreamConfig, Tcp};
use dope::runtime::random::HashState;
use dope_fiber::net::server::{Config, Listener, Plan};
use dope_fiber::task::{storage::Scope, storage::fixed::schedule::Pool};
use dope_test::{
    harness::{Executor, peer::Peer, scenario},
    turn::replay::Observed,
};
use o3::{base::cell::region, depot::capacity::Count};

pub mod common;
use common::First;

use common::{
    network::accept::{CancelFirst, Probe},
    storage::policies::owner::Stamp,
};

#[test]
fn accept_exhaustion() {
    use common::network::accept::Error;
    use dope::core::{Errno, io::socket::option::Period};
    use dope_test::turn::{self, Reach as _};
    use std::time::Duration;

    let rejected =
        Period::try_from(Duration::from_secs(i32::MAX as u64)).expect("ABI-representable interval");
    for (no_delay, cancel, interval) in [
        (None, false, None),
        (Some(Switch::On), false, None),
        (None, true, None),
        (None, false, Some(rejected)),
    ] {
        let held = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener address");
        let addr = held.local_addr();
        let capacity = if cancel {
            Capacity::fixed::<2>()
        } else {
            Capacity::fixed::<1>()
        };
        let plan = Plan::<Identity>::new(capacity, Identity);
        let setup = Needs::from_tree(&plan)
            .and_then(|needs| needs.resolve::<Balanced>())
            .expect("driver configuration");
        Executor::audit(setup, [Id::fixed::<0>()], |core, domains, seed| {
            let accepted = Cell::new(false);
            let probe = Probe {
                accepted: cancel.then_some(&accepted),
                ..Probe::default()
            };
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let storage = plan.try_build(core.driver().storage()).expect("port");
            {
                let watch = Watch::new();
                let listener = Listener::<KeyTag<0>, Tcp, Identity, _>::adopt(
                    &storage,
                    Config {
                        direct_flights: 0.into(),
                        stream: StreamConfig {
                            no_delay,
                            keep_alive_interval: interval,
                            ..Default::default()
                        },
                        egress: Default::default(),
                        bound: held,
                        wire: Identity,
                    },
                    |cause| cause.eliminate(),
                    hash,
                    &watch,
                    core.driver(),
                    (First::route(seed), domains),
                )
                .expect("install listener");
                let handle = listener.handle();
                PROPAGATE
                    .run(
                        core,
                        Observed::direct(listener, &probe),
                        scenario::TIMEOUT,
                        |app| {
                            if interval.is_some() {
                                let peer = Peer::at(addr).try_connect().expect("connect");
                                peer.nonblock(true);
                                assert!(app.drain(&peer).is_empty());
                                assert_eq!(
                                    probe.failure.take(),
                                    Some(Error::Rejected(Errno::INVALID_ARGUMENT))
                                );
                                assert!(
                                    app.drive((), turn::TEST.poll_once(handle.accept()))?
                                        .is_none()
                                );
                                return Ok(());
                            }
                            let (mut io, peer) = if cancel {
                                let mut tasks = pin!(
                                    Pool::try_owned(
                                        Count::new(2),
                                        owner::Capacity::new(NonZero::<u32>::MIN),
                                    )
                                    .expect("accept task storage")
                                );
                                let owner = owner::Owner::from(Stamp(
                                    owner::Lane::from(SlotIndex::ZERO),
                                    owner::Generation::from_u32(0),
                                ));
                                assert!(tasks.as_ref().owners().register(owner).is_ok());
                                let (result, peer) =
                                    region::Seed::scope(&mut tasks, |seed, source| {
                                        let token = seed.token();
                                        let source = source.as_mut();
                                        let tasks = Scope::new(source, token);
                                        app.run_turns(
                                            scenario::TIMEOUT,
                                            CancelFirst {
                                                tasks,
                                                owner,
                                                handle,
                                                accepted: &accepted,
                                                addr,
                                                peer: None,
                                                first: None,
                                            },
                                        )
                                    })
                                    .expect("surviving waiter must wake after cancellation")
                                    .ok()
                                    .expect("waiter admission and peer connection");
                                (
                                    result
                                        .ok()
                                        .expect("surviving waiter must accept the connection"),
                                    peer.expect("connected peer"),
                                )
                            } else {
                                app.drive(
                                    (),
                                    dope_fiber::fiber!('_ => async move {
                                        let peer = Peer::at(addr)
                                            .try_read(scenario::TIMEOUT)
                                            .expect("connect");
                                        let io = handle.accept().await.ok().expect("accept");
                                        (io, peer)
                                    }),
                                )?
                            };
                            app.drive(
                                (),
                                dope_fiber::fiber!('_ => async move {
                                    assert!(io.write_all(b"x").await.is_ok(), "reply");
                                    let mut reply = [0];
                                    peer.read_exact(&mut reply).expect("accepted reply");
                                    assert_eq!(reply, *b"x");
                                }),
                            )
                        },
                    )
                    .expect("drive listener")
                    .expect("accept progresses");
            }
            assert_eq!(probe.failure.get(), None, "retain exhausted completion");
            assert_ne!(
                probe.seen.get() & 1,
                0,
                "accept credit exhausted before dispatch"
            );
        });
    }
}

#[test]
fn completion_failure() {
    use std::{
        net::{SocketAddr, TcpListener},
        os::fd::AsFd as _,
    };

    use dope::manifold::network::listener::AcceptError;
    use dope_core::{
        Backend, Errno,
        dope_sys::io::socket::{How, Socket as _},
        io::event::net::accept::Failure,
    };
    use dope_fiber::net::server::accept::Error;
    use dope_test::turn;

    use common::network::accept::{Native, NativeReport};

    let fault = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener address");
    let bound = fault.try_clone().expect("listener fault descriptor");
    let plan = Plan::<Identity>::new(Capacity::fixed::<1>(), Identity);
    let reports = NativeReport::default();
    let setup = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("driver configuration");
    Executor((), setup)
        .try_run(&mut &reports, |core, domains, seed| {
            let probe = Probe::default();
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let storage = plan
                .try_build(core.driver().storage())
                .expect("listener port");
            {
                let watch = Watch::new();
                let listener = Listener::<KeyTag<0>, Native, Identity, _>::adopt(
                    &storage,
                    Config {
                        direct_flights: 0.into(),
                        stream: Default::default(),
                        egress: Default::default(),
                        bound,
                        wire: Identity,
                    },
                    |cause| cause.eliminate(),
                    hash,
                    &watch,
                    core.driver(),
                    (First::route(seed), domains),
                )
                .expect("install listener");
                let shutdown = Backend::shutdown::<Errno>(fault.as_fd(), How::READ);
                if let Err(error) = shutdown {
                    assert_eq!(std::env::consts::OS, "macos");
                    assert!(error.is_not_conn(), "listener shutdown: {error:?}");
                }
                let handle = listener.handle();
                PROPAGATE
                    .run(
                        core,
                        Observed::direct(listener, &probe),
                        scenario::TIMEOUT,
                        |app| {
                            if shutdown.is_err() {
                                assert!(
                                    app.drive((), turn::TEST.poll_once(handle.accept()))
                                        .expect("poll live listener")
                                        .is_none()
                                );
                                return;
                            }
                            let timeout = turn::Harness::new(scenario::TIMEOUT);
                            for _ in 0..2 {
                                let accepted = timeout
                                    .try_run(app, handle.accept())
                                    .expect("terminal accept must wake");
                                assert!(matches!(
                                    accepted,
                                    Err(Error::Listener(AcceptError::Completion(
                                        Failure::Syscall(error)
                                    ))) if Some(Failure::Syscall(error)) == reports.cause.get()
                                ));
                            }
                        },
                    )
                    .expect("listener retirement");
                assert_eq!(
                    probe.failure.get(),
                    None,
                    "failure needs no application credit"
                );
                if shutdown.is_ok() {
                    assert_ne!(probe.seen.get() & 1, 0, "native accept completion");
                }
            }
        })
        .expect("driver lifecycle");
    match reports.cause.get() {
        Some(cause) => {
            assert_eq!(reports.count.get(), 1, "one exact native failure report");
            assert_eq!(cause, Failure::Syscall(Errno::INVALID_ARGUMENT));
        }
        None => {
            assert_eq!(std::env::consts::OS, "macos");
            assert_eq!(reports.count.get(), 0);
        }
    }
}
