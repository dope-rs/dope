use dope::{
    core::driver::{ storage::Value},
    manifold::{app::Host, network::listener::Domain},
    runtime::executor::session::Completion,
};
use dope_core::driver::route::KeyTag;
use dope_test::harness::scenario;
pub mod common;

use std::task::Poll;

use dope::core::driver::route::{FrameworkTag, Id, Tag, kind};
use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::settings::claim::Needs;
use dope::core::io::socket;
use dope::core::io::socket::Backlog;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::{Identity, domain};
use dope::runtime::executor::drive;
use dope_fiber::{
    BlockOn as _,
    abi::poll_fn,
    net::{
        error::read::Read,
        read::Lease,
        server::{Config, Listener, Plan},
    },
};
use dope_test::{
    fibers,
    harness::{
        GUARD,
        peer::{self, Peer},
    },
    reclaim::Reports,
};
use o3::buffer::Source as _;

use crate::common::network::rounds::listener::*;

#[test]
fn fiber_listener_roundtrip() {
    let mut finish = Completion::new();
    let held = socket::Listener::bind(([127, 0, 0, 1], 0).into())
        .expect("listener address must be reserved");
    let addr = held.local_addr();
    let plan = Plan::<Identity>::new(Capacity::fixed::<MAX_CONN>(), Identity);
    let config = (Needs::from_tree(&plan).and_then(|needs| needs.resolve::<Balanced>()))
        .expect("listener driver requirements must resolve");
    use dope::core::driver::life::creation::Attempt;
    let mut create = Attempt::new();
    let result = dope::runtime::executor::Build::try_build((), &mut create, config);
    result
        .as_ref()
        .map_err(|error| error.kind())
        .expect("listener executor must initialize");
    let Ok(exec) = result else {
        return;
    };
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    {
        let input = Value::new(plan);
        let mut teardown = dope::core::driver::life::domain::Teardown::default();
        let result = dope::runtime::executor::enter(
            exec,
            &mut teardown,
            input,
            dope_test::scope::Run::new(move |loan, mut sess| {
                let hash = dope::runtime::random::HashState::new(&sess.driver(), Domain::DEFAULT);
                let plan = loan.pinned().get_ref();
                let storage =
                    (plan.try_build(sess.driver().storage)).expect("listener port must initialize");
                {
                    let watch = dope::manifold::network::listener::Watch::new();
                    let listener = Listener::<KeyTag<0>, Tcp, Identity, _>::adopt(
                        &storage,
                        Config {
                            direct_flights: 0.into(),
                            bind: addr,
                            backlog: Backlog::fixed::<16>(),
                            stream: Default::default(),
                            transport: Default::default(),
                            egress: Default::default(),
                            bound: held,
                            wire: domain::Local::new(Identity),
                        },
                        |cause| cause.eliminate(),
                        hash,
                        &watch,
                        &mut sess.driver(),
                    )
                    .expect("listener pool must be adopted");
                    let pool = listener.handle();
                    let peer = Peer::at(addr).try_connect().expect("client connect");
                    peer.set_nodelay(true).expect("client nodelay");
                    peer.read_wait(Some(GUARD)).expect("client read timeout");
                    peer.write_wait(Some(GUARD)).expect("client write timeout");
                    peer.write_all(b"abcdefg")
                        .expect("client prefix must be written");
                    let app = Host::new(listener);
                    let driven = (sess.with_quiesce(&mut finish, app, scenario::TIMEOUT, |mut app| -> Result<(), drive::Error> {
                            let accepted = app.block_on(pool.accept())?;
                            let mut stream = accepted.ok().expect("listener must accept the peer");
                            app.block_on(dope_fiber::fiber!('_ => async move {
                                let mut retained: Option<Lease<'_, '_, '_, Identity>> = None;
                                let mut prefix = Vec::with_capacity(5);
                                while prefix.len() < 5 {
                                    if retained.as_ref().is_none_or(|lease| lease.is_empty()) {
                                        drop(retained.take());
                                        let read = stream.read().await;
                                        retained = (read).ok().expect("prefix read must succeed");
                                    }
                                    let lease = retained
                                        .as_mut()
                                        .expect("prefix read must retain a lease");
                                    try_append(lease, &mut prefix, 5).expect("consume received prefix");
                                }
                                let mut tail = Vec::with_capacity(2);
                                while tail.len() < 2 {
                                    if retained.as_ref().is_none_or(|lease| lease.is_empty()) {
                                        drop(retained.take());
                                        let read = stream.read().await;
                                        retained = (read).ok().expect("tail read must succeed");
                                    }
                                    let lease = retained
                                        .as_mut()
                                        .expect("tail read must retain a lease");
                                    try_append(lease, &mut tail, 2).expect("consume received prefix");
                                }
                                {
                                    let exhausted = retained
                                        .take()
                                        .expect("prefix and tail must retain the final lease");
                                    assert!(exhausted.is_empty());
                                }
                                let output = fibers::TEST.poll_once(stream.write_all(b"discarded")).await;
                                assert!(output.is_none());
                                let sent = stream.write_all(b"!").await;
                                (sent).ok().expect("acknowledgement write must succeed");
                                let mut ack = [0; 1];
                                peer.read_exact(&mut ack).expect("client acknowledgement must be read");
                                assert_eq!(ack, *b"!");
                                peer.write_all(b"xyz").expect("client tail must be written");
                                let mut retained: Option<Lease<'_, '_, '_, Identity>> = None;
                                let mut reused = Vec::with_capacity(3);
                                while reused.len() < 3 {
                                    if retained.as_ref().is_none_or(|lease| lease.is_empty()) {
                                        drop(retained.take());
                                        let read = stream.read().await;
                                        retained = (read).ok().expect("reused stream read must succeed");
                                    }
                                    let lease = retained
                                        .as_mut()
                                        .expect("reused stream read must retain a lease");
                                    try_append(lease, &mut reused, 3).expect("consume received prefix");
                                }
                                {
                                    let exhausted = retained
                                        .take()
                                        .expect("reused read must retain the final lease");
                                    assert!(exhausted.is_empty());
                                }
                                let sent = stream.write_all(b"pong").await;
                                (sent).ok().expect("reply write must succeed");
                                let mut reply = [0; 4];
                                peer.read_exact(&mut reply).expect("client reply must be read");
                                assert_eq!(reply, *b"pong");
                                Peer::try_reset(&peer).expect("client reset on close");
                                drop(peer);
                                assert!(matches!(
                                    stream.read().await,
                                    Err(Read::Transport(error))
                                        if error.is_reset()
                                ));
                                assert_eq!(prefix, b"abcde");
                                assert_eq!(tail, b"fg");
                                assert_eq!(reused, b"xyz");
                            }))
                        })).expect("listener test application must finish");
                    ((driven).expect("listener fiber stalled"));
                }
            }),
            |event| reports.push(event),
        );
        assert!(
            reports
                .events()
                .expect("reclamation observations")
                .is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );

        assert!(result.is_ok(), "listener driver must finish");
    };
}

#[test]
fn cancelled_inflight_reuses_slot() {
    use std::{net::Shutdown, pin::pin};

    use dope::manifold::network::connection::event::SendFailure;
    use dope::net::tcp::StreamConfig;
    use dope_fiber::{abi::Task, net::error::read::Transmit};

    for drop_first in [false, true] {
        let payload = vec![b'x'; 1 << 20];
        let held = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener address");
        let addr = held.local_addr();
        let plan = Plan::<Identity>::new(Capacity::fixed::<1>(), Identity);
        let setup = dope::core::driver::settings::claim::Needs::from_tree(&plan)
            .and_then(|needs| needs.resolve::<Balanced>())
            .expect("driver configuration");
        let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
        dope_test::scope::Driver::new(setup).run(
            dope::core::driver::storage::Value::new((plan, payload.as_slice())),
            dope_test::scope::Run::new(|loan, mut sess| {
                    let mut finish = Completion::new();
                    let hash = dope::runtime::random::HashState::new(&sess.driver(), Domain::DEFAULT);
                    let (plan, payload) = loan.pinned().get_ref();
                    let payload = *payload;
                    let storage = plan
                        .try_build(sess.driver().storage)
                        .expect("listener port");
                    {
                        let watch = dope::manifold::network::listener::Watch::new();
                        let listener = Listener::<KeyTag<0>, Tcp, Identity, _>::adopt(
                            &storage,
                            Config {
                                                        direct_flights: 0.into(),
                                                        bind: addr,
                                                        backlog: Backlog::fixed::<1>(),
                                                        stream: StreamConfig {
                                                            send_buffer_size: Some(4096usize.try_into().expect("send buffer")),
                                                            ..Default::default()
                                                        },
                                                        transport: Default::default(),
                                                        egress: Default::default(),
                                                        bound: held,
                                                        wire: domain::Local::new(Identity),
                                                    },
                            |cause| cause.eliminate(),
                            hash,
                            &watch,
                            &mut sess.driver(),
                        ).expect("listener installation");
                        let handle = listener.handle();
                        sess.with_quiesce(
                            &mut finish,
                            Host::new(listener),
                            scenario::TIMEOUT,
                            |mut app| -> Result<(), drive::Error> {
                                let peer = Peer::at(addr).try_connect().expect("first peer connect");
                                peer.set_nodelay(true).expect("peer nodelay");
                                peer.read_wait(Some(GUARD)).expect("peer read timeout");
                                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                                peer.shutdown(Shutdown::Write).expect("peer EOF");
                                peer.nonblock(true);
                                let mut old = Some(app.block_on(handle.accept())?.ok().expect("first accept"));
                                assert!(matches!(app.block_on(old.as_mut().expect("first owner").read())?, Ok(None)));
                                        {
                                            let mut write = pin!(Task::new(old.as_mut().expect("first owner").write_all(payload)));
                                            assert!(app.block_on(fibers::TEST.poll_once(write.as_mut()))?.is_none());
                                            let mut byte = [0];
                                            fibers::TEST.try_run(&mut app, poll_fn(|context| {
                                                match peer.read(&mut byte) {
                                                    Ok(0) => Poll::Ready(Err(peer::Error::UnexpectedEof)),
                                                    Err(peer::Error::Syscall(error)) if error.is_block() || error.is_intr() => {
                                                        context.wake();
                                                        Poll::Pending
                                                    }
                                                    result => Poll::Ready(result),
                                                }
                                            })).expect("native send progress").expect("submitted payload");
                                            assert_eq!(byte, [b'x']);
                                            assert!(app.block_on(fibers::TEST.poll_once(write.as_mut()))?.is_none(), "the backend must still own the incomplete send");
                                        }
                                        {
                                            let waiting = old.as_mut().expect("first owner").write_all(b"waiting");
                                            assert!(app.block_on(fibers::TEST.poll_once(waiting))?.is_none(), "the cancelled native send still owns the slot");
                                        }
                                        if drop_first {
                                            drop(old.take());
                                        }
                                        Peer::try_reset(&peer).expect("reset on close");
                                        drop(peer);
                                        if let Some(io) = old.as_mut() {
                                            fibers::TEST.try_run(&mut app, dope_fiber::fiber!('_ => async move {
                                                loop {
                                                    match io.read().await {
                                                        Err(Read::Transmit(Transmit::Io(SendFailure::Queued(error)))) => {
                                                            assert!(error.is_pipe() || error.is_reset());
                                                            break;
                                                        }
                                                        Ok(None) => fibers::Yield::new().await,
                                                        _ => panic!("cancelled send must report its native failure"),
                                                    }
                                                }
                                            })).expect("late send failure");
                                        }
                                let peer = Peer::at(addr).try_connect().expect("replacement connect");
                                peer.set_nodelay(true).expect("replacement nodelay");
                                peer.read_wait(Some(GUARD)).expect("replacement read timeout");
                                peer.write_wait(Some(GUARD)).expect("replacement write timeout");
                                        let mut io = app.block_on(handle.accept())?.ok().expect("capacity one must accept again");
                                        drop(old);
                                        app.block_on(io.write_all(b"ok"))?.ok().expect("replacement write");
                                        drop(io);
                                let mut response = [0; 2];
                                peer.read_exact(&mut response).expect("replacement reply");
                                assert_eq!(&response, b"ok");
                                Ok(())
                            },
                        )
                        .expect("listener lifecycle")
                        .expect("listener progress");
                    }
                }),
            |event| reports.push(event),
            |result| { result.as_ref().map_err(|error| error.cause()).expect("driver lifecycle"); },
        );
        assert!(
            reports.events().expect("native reclamation").is_empty(),
            "unexpected reclamation: {reports:?}"
        );
    }
}
