use dope_core::executor::{Build as _, session::Session};
pub mod common;

use common::manifold::listener::reached;

use std::{io::Write as _, net::TcpStream, rc::Rc, time::Duration};

use common::{
    manifold::listener::{
        finish::{close::control::Control, scoped},
        trace::One,
    },
    observed::{App, Observed, State},
    scenario::case::Listener,
};
use dope_core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope_manifold::network::wire::{Identity, domain};
use dope_manifold::{app::env::Bundle, network::listener, timing::Throughput};
use dope_net::tcp::Tcp;
use dope_runtime::random;
use dope_test::{
    fibers,
    harness::{
        observe::Trace,
        peer::Peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};

#[test]
fn replays_owner() {
    let closed = Gate::new();
    let done = Gate::new();
    let seen = Rc::new(Trace::new());
    let setup = Listener::new::<4>(Default::default());
    let (logic, wiring) = (
        scoped::App {
            closed: closed.clone(),
            retired: done.clone(),
            seen: Rc::clone(&seen),
        },
        Identity,
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Identity, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    Peer::at(case.inspect().local_addr())
                        .exchange(b"one receive owner".to_vec(), |peer| {
                            reached(fibers::TEST.try_wait(case, &closed, 1), closed.hits(), 1);
                            reached(fibers::TEST.try_wait(case, &done, 1), done.hits(), 1);
                            let reply = peer.finish().expect("peer finish").expect("peer I/O");
                            assert!(reply.is_empty());
                        })
                        .expect("peer spawn");
                },
                |native| {
                    native
                        .expect("native lifecycle")
                        .expect("application lifecycle")
                },
            )
            .expect("listener layout");
        assert!(
            reports.events().expect("reclaimed events").is_empty(),
            "{reports:?}"
        );
    }
    let seen = seen.values().expect("scoped observations");
    assert!(
        matches!(&*seen, [
        scoped::Event::Chunk(first), scoped::Event::Chunk(replay), scoped::Event::Consumed,
    ] if first == replay && first == b"one receive owner"),
        "scoped receive events: {seen:?}"
    );
}

#[test]
fn replay_preserves_wake() {
    let state = Rc::new(State::default());

    let config = One::driver().expect("listener layout");
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, scope| {
            let hash = random::HashState::new(scope.driver(), listener::Domain::DEFAULT);
            let install = listener::Install::<KeyTag<0>, Bundle<Tcp, Control, Throughput>, _>::new(
                One::config(),
                domain::Local::new(()),
            );
            let logic = App(Rc::clone(&state));
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, scope.driver())
                .expect("install listener");
            let listener = prepared
                .build(logic, &watch, scope.driver())
                .expect("install listener");
            let addr = listener.local_addr();
            let result = Session::run_for(
                scope,
                Observed {
                    listener,
                    state: Rc::clone(&state),
                    pending: None,
                },
                Duration::from_secs(2),
                |app| {
                    let mut peer = TcpStream::connect(addr).expect("connect peer");
                    peer.write_all(b"A").expect("write parked receive");
                    reached(
                        fibers::TEST.try_wait(app, &state.received, 2),
                        state.received.hits(),
                        2,
                    );
                    assert_eq!(state.bytes.get(), 1);
                },
            );
            assert!(result.is_ok(), "finish replay application");
        },
        |native| native.expect("native lifecycle"),
    );

    reports.closed().expect("reclaimed close operations");
    assert_eq!(
        state.early.get(),
        0,
        "receive must follow the exhausted replay"
    );
}
