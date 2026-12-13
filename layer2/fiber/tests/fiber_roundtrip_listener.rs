use crate::common::poll::Probe as _;
use dope::manifold::network::listener::{Domain, Watch};
use dope_core::{Backend, dope_sys::io::socket::option::Source as _};
use dope_core::{driver::route::KeyTag, executor::session::PROPAGATE};
use dope_fiber::session::Drive as _;
use dope_test::harness::{Executor, scenario};
pub mod common;
use common::First;

use std::{
    io::{Read as _, Write as _},
    os::unix::net::UnixStream,
    task::Poll,
};

use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{FrameworkTag, Id, Tag, kind};
use dope::core::driver::settings::claim::Needs;
use dope::core::executor::drive;
use dope::core::io::socket;
use dope::core::io::transfer::Length as _;
use dope::manifold::network::wire::Identity;
use dope::manifold::timing::Balanced;
use dope::net::{tcp::Tcp, unix::Unix};
use dope::runtime::random::HashState;
use dope_fiber::net::{
    error::read::{Edge, Read},
    server::{Config, Listener, Plan},
};
use dope_fiber::task::{PollFn, Task};
use dope_test::{
    harness::{
        GUARD,
        peer::{self, Peer},
        support::file::Directory,
    },
    turn,
    turn::replay::Observed,
};

use crate::common::network::rounds::CopyTo as _;

#[test]
fn fiber_listener_roundtrip() {
    let held = socket::Listener::bind(([127, 0, 0, 1], 0).into())
        .expect("listener address must be reserved");
    let addr = held.local_addr();
    assert_ne!(addr.port(), 0);
    let plan = Plan::<Identity>::new(Capacity::fixed::<8>(), Identity);
    let config = (Needs::from_tree(&plan).and_then(|needs| needs.resolve::<Balanced>()))
        .expect("listener driver requirements must resolve");

    Executor::audit(
        config,
        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        |core, domains, seed| {
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let storage = plan
                .try_build(core.driver().storage())
                .expect("listener port must initialize");
            {
                let watch = Watch::new();
                let listener = Listener::<KeyTag<0>, Tcp, Identity, _>::adopt(
                    &storage,
                    Config {
                        direct_flights: 0.into(),
                        stream: Default::default(),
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
                .expect("listener pool must be adopted");
                let pool = listener.handle();
                let peer = Peer::at(addr).try_read(GUARD).expect("client connect");
                peer.set_nodelay(true).expect("client nodelay");
                peer.write_wait(Some(GUARD)).expect("client write timeout");
                peer.write_all(b"abcdefg")
                    .expect("client prefix must be written");
                let driven = PROPAGATE.run(core, listener, scenario::TIMEOUT, |app| -> Result<(), drive::Error> {
                            let accepted = app.drive((), pool.accept())?;
                            let mut stream = accepted.ok().expect("listener must accept the peer");
                            app.drive((), dope_fiber::fiber!('_ => async move {
                                let mut prefix = Vec::with_capacity(5);
                                let mut tail = Vec::with_capacity(2);
                                while tail.len() < 2 {
                                    let mut lease = stream.read().await.ok().flatten().expect("prefix and tail");
                                    lease.try_copy_to(&mut prefix, 5).expect("prefix");
                                    if !lease.is_empty() {
                                        lease.try_copy_to(&mut tail, 2).expect("tail");
                                    }
                                    assert!(lease.is_empty());
                                }
                                let output = turn::TEST.poll_once(stream.write_all(b"discarded")).await;
                                assert!(output.is_none());
                                stream.write_all(b"!").await.ok().expect("reply");
                                let mut ack = [0; 1];
                                peer.read_exact(&mut ack).expect("client acknowledgement must be read");
                                assert_eq!(ack, *b"!");
                                peer.write_all(b"xyz").expect("client tail must be written");
                                let mut reused = Vec::with_capacity(3);
                                while reused.len() < 3 {
                                    let mut lease = stream.read().await.ok().flatten().expect("reused");
                                    lease.try_copy_to(&mut reused, 3).expect("consume reused");
                                    assert!(lease.is_empty());
                                }
                                stream.write_all(b"pong").await.ok().expect("reply");
                                let mut reply = [0; 4];
                                peer.read_exact(&mut reply).expect("client reply must be read");
                                assert_eq!(reply, *b"pong");
                                Backend::reset::<peer::Error>(&peer).expect("client reset on close");
                                drop(peer);
                                assert!(matches!(
                                    stream.read().await,
                                    Err(Read::Edge(Edge::Transport(error)))
                                        if error.is_reset()
                                ));
                                assert_eq!(prefix, b"abcde");
                                assert_eq!(tail, b"fg");
                                assert_eq!(reused, b"xyz");
                            }))
                        }).expect("listener test application must finish");
                driven.expect("listener fiber stalled");
            }
        },
    );
}

#[test]
fn unix_listener_roundtrip() {
    use common::network::accept::Probe;
    use dope::net::unix::StreamConfig;
    use std::io::ErrorKind;

    let root = Directory::try_new("u", |result| result.expect("fixture directory cleanup"))
        .expect("socket directory");
    let plan = Plan::<Identity>::new(Capacity::fixed::<8>(), Identity);
    let config = (Needs::from_tree(&plan).and_then(|needs| needs.resolve::<Balanced>()))
        .expect("listener driver requirements must resolve");
    let recv = Some(4096usize.try_into().expect("receive buffer"));
    let send = Some(8192usize.try_into().expect("send buffer"));
    for (name, recv, send) in [("d", None, None), ("r", recv, None), ("s", None, send)] {
        let tune = recv.is_some() || send.is_some();
        let path = root.path().join(name);
        let addr = socket::Unix::from_path(&path).expect("Unix address");
        let held = addr.listen().expect("Unix listener");
        assert!(held.local_addr() == addr);
        let probe = Probe::default();
        Executor::audit(
            config,
            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
            |core, domains, seed| {
                let hash = HashState::new(core.driver(), Domain::DEFAULT);
                let storage = plan
                    .try_build(core.driver().storage())
                    .expect("listener port must initialize");
                let watch = Watch::new();
                let listener = Listener::<KeyTag<0>, Unix, Identity, _>::adopt(
                    &storage,
                    Config {
                        direct_flights: 0.into(),
                        stream: StreamConfig {
                            recv_buffer_size: recv,
                            send_buffer_size: send,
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
                .expect("listener pool must be adopted");
                let pool = listener.handle();
                let mut peer = UnixStream::connect(&path).expect("client connect");
                peer.set_read_timeout(Some(GUARD))
                    .expect("client read timeout");
                peer.set_write_timeout(Some(GUARD))
                    .expect("client write timeout");
                peer.write_all(b"ping").expect("client request");
                let driven = PROPAGATE
                    .run(
                        core,
                        Observed::direct(listener, &probe),
                        scenario::TIMEOUT,
                        |app| -> Result<(), drive::Error> {
                            let accepted = app.drive((), pool.accept())?;
                            let mut stream = accepted.ok().expect("listener must accept the peer");
                            if tune {
                                assert_ne!(probe.seen.get() & 2, 0);
                            }
                            app.drive(
                                (),
                                dope_fiber::fiber!('_ => async move {
                                    let mut request = Vec::with_capacity(4);
                                    while request.len() < 4 {
                                        let mut lease = stream.read().await.ok().flatten().expect("request");
                                        lease.try_copy_to(&mut request, 4).expect("consume request");
                                        assert!(lease.is_empty());
                                    }
                                    assert_eq!(request, b"ping");
                                    stream.write_all(b"pong").await.ok().expect("reply");
                                    let mut reply = [0; 4];
                                    peer.read_exact(&mut reply).expect("client reply must be read");
                                    assert_eq!(reply, *b"pong");
                                    drop(peer);
                                    assert!(matches!(stream.read().await, Ok(None)));
                                }),
                            )
                        },
                    )
                    .expect("listener test application must finish");
                driven.expect("listener fiber stalled");
            },
        );
        assert_eq!(probe.failure.get(), None);
        if !tune {
            assert_eq!(probe.seen.get() & 2, 0);
        }
        assert!(path.exists());
        assert!(matches!(
            UnixStream::connect(&path),
            Err(error) if error.kind() == ErrorKind::ConnectionRefused
        ));
    }
}

#[test]
fn writes_after_eof() {
    use dope::manifold::{
        client::conn::Transmit::Io,
        network::{conn::event::SendFailure, listener::conn::Transmit::Send},
    };
    use dope::net::tcp::StreamConfig;
    use dope_fiber::net::error::Write;
    use dope_test::reclaim::Reports;
    use std::{net::Shutdown, pin::pin};

    enum Reset {
        BeforeWrite,
        DuringWrite,
        AfterDrop,
    }

    let payload = vec![b'x'; 1 << 20];
    let payload = payload.as_slice();
    let plan = Plan::<Identity>::new(Capacity::fixed::<1>(), Identity);
    let setup = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("driver configuration");
    for reset in [Reset::BeforeWrite, Reset::DuringWrite, Reset::AfterDrop] {
        let held = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener address");
        let addr = held.local_addr();
        let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
        Executor((), setup).try_run(&mut reports, |core, domains, seed| {
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let storage = plan
                .try_build(core.driver().storage())
                .expect("listener port");
            let watch = Watch::new();
            let listener = Listener::<KeyTag<0>, Tcp, Identity, _>::adopt(
                &storage,
                Config {
                    direct_flights: 0.into(),
                    stream: StreamConfig {
                        send_buffer_size: Some(4096usize.try_into().expect("send buffer")),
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
            .expect("listener installation");
            let handle = listener.handle();
            if matches!(reset, Reset::BeforeWrite) {
                let peer = Peer::at(addr).try_read(GUARD).expect("peer connection");
                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                peer.set_nodelay(true).expect("peer no delay");
                peer.write_all(b"tail").expect("peer tail");
                peer.shutdown(Shutdown::Write).expect("peer EOF");

                PROPAGATE
                    .run(core, listener, scenario::TIMEOUT, |app| {
                        app.drive((), dope_fiber::fiber!('_ => async move {
                            let mut io = handle.accept().await.ok().expect("accept");
                            let mut tail = Vec::new();
                            while let Some(mut chunk) = io.read().await.ok().expect("receive") {
                                chunk.try_copy_to(&mut tail, usize::MAX).expect("consume tail");
                            }
                            assert_eq!(tail, b"tail");
                            assert!(matches!(io.read().await, Ok(None)));
                            io.write_all(b"o").await.ok().expect("first write after EOF");
                            io.write_all(b"k").await.ok().expect("second write after EOF");
                            let mut response = [0; 2];
                            peer.read_exact(&mut response).expect("reply after EOF");
                            assert_eq!(&response, b"ok");
                            Backend::reset::<peer::Error>(&peer).expect("reset on close");
                            drop(peer);
                            assert!(matches!(io.write_all(payload).await,
                                Err(Write::ConnectionFailed { payload: Some(owner) })
                                    if std::ptr::eq(owner.as_ref(), payload)
                            ));
                            assert!(matches!(io.read().await,
                                Err(Read::Edge(Edge::Transmit(Send(Io(SendFailure::Queued(error))))))
                                    if error.is_pipe() || error.is_reset()
                            ));
                            assert!(matches!(io.read().await, Ok(None)));
                        }))
                    })
                    .expect("listener lifecycle")
                    .expect("listener progress");
                return;
            }
            PROPAGATE.run(core,
                listener,
                scenario::TIMEOUT,
                |app| -> Result<(), drive::Error> {
                    let peer = Peer::at(addr).try_read(GUARD).expect("first peer connect");
                    peer.set_nodelay(true).expect("peer nodelay");
                    peer.write_wait(Some(GUARD)).expect("peer write timeout");
                    peer.shutdown(Shutdown::Write).expect("peer EOF");
                    peer.nonblock(true);
                    let mut old = app.drive((), handle.accept())?.ok().expect("first accept");
                    assert!(matches!(app.drive((), old.read())?, Ok(None)));
                    {
                        let mut write = pin!(Task::new(old.write_all(payload)));
                        assert!(app.drive((), turn::TEST.poll_once(write.as_mut()))?.is_none());
                        let mut byte = [0];
                        turn::TEST.try_run(app, PollFn::new(|context| {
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
                        assert!(app.drive((), turn::TEST.poll_once(write.as_mut()))?.is_none(), "the backend must still own the incomplete send");
                    }
                    {
                        let waiting = old.write_all(b"waiting");
                        assert!(app.drive((), turn::TEST.poll_once(waiting))?.is_none(), "the cancelled native send still owns the slot");
                    }
                    let mut old = if matches!(reset, Reset::AfterDrop) {
                        drop(old);
                        None
                    } else {
                        Some(old)
                    };
                    Backend::reset::<peer::Error>(&peer).expect("reset on close");
                    drop(peer);
                    if let Some(io) = old.as_mut() {
                        turn::TEST.try_run(app, dope_fiber::fiber!('_ => async move {
                            loop {
                                match io.read().await {
                                    Err(Read::Edge(Edge::Transmit(Send(Io(SendFailure::Queued(error)))))) => {
                                        assert!(error.is_pipe() || error.is_reset());
                                        break;
                                    }
                                    Ok(None) => crate::common::poll::Yield::new().await,
                                    _ => panic!("cancelled send must report its native failure"),
                                }
                            }
                        })).expect("late send failure");
                    }
                    let peer = Peer::at(addr).try_read(GUARD).expect("replacement connect");
                    peer.set_nodelay(true).expect("replacement nodelay");
                    peer.write_wait(Some(GUARD)).expect("replacement write timeout");
                    let mut io = app.drive((), handle.accept())?.ok().expect("capacity one must accept again");
                    drop(old);
                    app.drive((), io.write_all(b"ok"))?.ok().expect("replacement write");
                    drop(io);
                    let mut response = [0; 2];
                    peer.read_exact(&mut response).expect("replacement reply");
                    assert_eq!(&response, b"ok");
                    Ok(())
                },
            )
            .expect("listener lifecycle")
            .expect("listener progress");
        }).expect("driver lifecycle");
        reports.assert_empty();
    }
}
