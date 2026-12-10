use std::{cell::Cell, num::NonZero, pin::pin};

use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{Id, KeyTag, indices::SlotIndex};
use dope::core::driver::{schedule::ready::task::owner, settings::claim::Needs, storage::Value};
use dope::core::executor::{
    Build as _,
    session::PROPAGATE,
    task::storage::{Scope, fixed::schedule::Pool},
};
use dope::core::io::socket;
use dope::core::io::socket::Backlog;
use dope::core::io::socket::option::Switch;
use dope::manifold::network::listener::{Domain, Watch};
use dope::manifold::network::wire::Identity;
use dope::manifold::timing::Balanced;
use dope::net::tcp::{StreamConfig, Tcp};
use dope::runtime::random::HashState;
use dope_fiber::net::server::{Config, Listener, Plan};
use dope_test::{
    harness::{peer::Peer, scenario},
    reclaim::Reports,
};
use o3::{base::cell::region, depot::capacity::Count};

pub mod common;

use common::{
    network::accept::{App, CancelFirst},
    storage::policies::owner::Stamp,
};

#[test]
fn accept_exhaustion() {
    for (no_delay, cancel) in [(None, false), (Some(Switch::On), false), (None, true)] {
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
        let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
        ().run(
            setup,
            Value::new(plan),
            (),
            &mut reports,
            |(), loan, core| {
                let seen = Cell::new(0);
                let failure = Cell::new(None);
                let accepted = Cell::new(false);
                let hash = HashState::new(core.driver(), Domain::DEFAULT);
                let plan = loan.pinned().get_ref();
                let storage = plan.try_build(core.driver().storage()).expect("port");
                {
                    let watch = Watch::new();
                    let listener = Listener::<KeyTag<0>, Tcp, Identity, _>::adopt(
                        &storage,
                        Config {
                            direct_flights: 0.into(),
                            bind: addr,
                            backlog: Backlog::fixed::<1>(),
                            stream: StreamConfig {
                                no_delay,
                                ..Default::default()
                            },
                            transport: Default::default(),
                            egress: Default::default(),
                            bound: held,
                            wire: Identity,
                        },
                        |cause| cause.eliminate(),
                        hash,
                        &watch,
                        core.driver(),
                    )
                    .expect("install listener");
                    let handle = listener.handle();
                    PROPAGATE
                        .run(
                            core,
                            App::new(listener, &seen, &failure, cancel.then_some(&accepted)),
                            scenario::TIMEOUT,
                            |app| {
                                let (mut io, peer) =
                                    if cancel {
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
                                        let (result, peer) = region::Token::scope_pinned(
                                            tasks.as_mut(),
                                            |token, source| {
                                                let tasks = Scope::new(source, token);
                                                app.drive(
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
                                            },
                                        )
                                        .expect("surviving waiter must wake after cancellation")
                                        .ok()
                                        .expect("waiter admission and peer connection");
                                        (
                                            result.ok().expect(
                                                "surviving waiter must accept the connection",
                                            ),
                                            peer.expect("connected peer"),
                                        )
                                    } else {
                                        app.drive((), dope_fiber::fiber!('_ => async move {
                                        let peer = Peer::at(addr)
                                            .try_read(scenario::TIMEOUT)
                                            .expect("connect");
                                        let io = handle.accept().await.ok().expect("accept");
                                        (io, peer)
                                    }))?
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
                assert_eq!(failure.get(), None, "retain exhausted completion");
                assert_ne!(seen.get() & 1, 0, "accept credit exhausted before dispatch");
            },
            |native| native.expect("driver lifecycle"),
        );
        reports.assert_empty();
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
    use dope_test::fibers;

    use common::network::accept::{Native, NativeReport};

    let fault = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener address");
    let addr = fault.local_addr().expect("bound address");
    let bound = fault.try_clone().expect("listener fault descriptor");
    let plan = Plan::<Identity>::new(Capacity::fixed::<1>(), Identity);
    let reports = NativeReport::default();
    ().run(
        Needs::from_tree(&plan)
            .and_then(|needs| needs.resolve::<Balanced>())
            .expect("driver configuration"),
        Value::new(plan),
        (),
        &mut &reports,
        |(), loan, core| {
            let seen = Cell::new(0);
            let failure = Cell::new(None);
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let storage = loan
                .pinned()
                .get_ref()
                .try_build(core.driver().storage())
                .expect("listener port");
            {
                let watch = Watch::new();
                let listener = Listener::<KeyTag<0>, Native, Identity, _>::adopt(
                    &storage,
                    Config {
                        direct_flights: 0.into(),
                        bind: addr,
                        backlog: Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                        bound,
                        wire: Identity,
                    },
                    |cause| cause.eliminate(),
                    hash,
                    &watch,
                    core.driver(),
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
                        App::new(listener, &seen, &failure, None),
                        scenario::TIMEOUT,
                        |app| {
                            if shutdown.is_err() {
                                assert!(
                                    app.drive((), fibers::TEST.poll_once(handle.accept()))
                                        .expect("poll live listener")
                                        .is_none()
                                );
                                return;
                            }
                            let timeout = fibers::Harness::new(scenario::TIMEOUT);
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
                assert_eq!(failure.get(), None, "failure needs no application credit");
                if shutdown.is_ok() {
                    assert_ne!(seen.get() & 1, 0, "native accept completion");
                }
            }
        },
        |native| native.expect("driver lifecycle"),
    );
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
