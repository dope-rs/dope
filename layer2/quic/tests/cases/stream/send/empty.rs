use dope::core::executor::Build as _;
use dope_quic::conn::life::options::{self, Options};

use crate::common::retry;

use crate::common::{
    peer, recovery,
    suite::{
        mux::dispatch::ReplyEvents,
        owners::Capture,
        peers::packet::{self, Session},
    },
};
use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::session,
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::stream::SendOutcome,
    errors::Code,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    stream::{
        release,
        send::{self, admit},
    },
    wire::stream::Direction,
};
use dope_test::harness::{
    peer::{Error, udp::Socket},
    scenario::TIMEOUT,
};
use dope_tls::config::keys;
use std::time::Duration;

#[test]
fn empty_owners() {
    let (identity, public) = peer::raw(0x39).expect("original identity");
    let defaults = peer::Config::default()
        .try_build()
        .expect("original peer options");
    let mut peer = Session::try_new(
        keys::Identity::client(public).expect("client TLS"),
        defaults.params(),
    )
    .expect("peer session");
    let initial = peer.initial().expect("client Initial");
    let mut options: options::Config = defaults.into();
    options.streams.max_send_bytes = 64;
    options.streams.max_send_resident = 64;
    options.streams.send_segments = 2;
    let options = Options::try_from(options).expect("original local send budgets");
    let plan = server::Plan::<0, receive::Copied>::new(
        retry::BIND,
        identity.server().expect("server TLS"),
        options,
        Config {
            packet_buffer_bytes: 1200,
            ..retry::ENDPOINT
        },
    )
    .expect("native endpoint plan");
    let input = u32::try_from(initial.len()).expect("protected Initial extent");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32u32).expect("receive entries"),
            Len::try_from(input).expect("protected input admission"),
        )))
        .expect("driver resources");
    let socket = Socket::bind(retry::BIND).expect("peer socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let (endpoint, timeout) = {
                let driver = core.driver();
                let timeout = driver
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(TIMEOUT)
                    .expect("native deadline");
                (
                    plan.bind(ReplyEvents::default(), driver)
                        .expect("native endpoint"),
                    timeout,
                )
            };
            let remote = endpoint.local_addr();
            session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                assert_eq!(
                    socket.send_to(&initial, remote).expect("Initial send"),
                    initial.len()
                );
                let finish = loop {
                    let mut buffer = [0; 2048];
                    let finished = match socket.recv_from(&mut buffer) {
                        Err(Error::Syscall(error)) if error.is_block() => None,
                        result => {
                            let (len, from) = result.expect("native handshake output");
                            assert_eq!(from, remote);
                            let _ = peer
                                .receive(&mut buffer[..len], &socket, remote, None)
                                .expect("peer handshake input");
                            match peer.finish(None) {
                                Err(packet::Error::NotDone) => None,
                                result => Some(result.expect("peer Finished")),
                            }
                        }
                    };
                    let mut turn = app.turn(()).expect("native handshake turn");
                    if let Some((endpoint, step)) = turn.step() {
                        assert!(!timeout.is_due(step.now()), "handshake deadline");
                        assert!(endpoint.handler().errors.is_empty());
                    }
                    if let Some(finish) = finished {
                        let _ = turn.finish().expect("finish handshake turn");
                        break finish;
                    }
                    turn.wait((), Duration::from_millis(10))
                        .expect("native handshake wait");
                };
                assert!(finish.len() <= initial.len(), "admitted handshake input");
                assert_eq!(
                    socket.send_to(&finish, remote).expect("Finished send"),
                    finish.len()
                );
                loop {
                    let mut turn = app.turn(()).expect("native admission turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        let now = step.now();
                        assert!(!timeout.is_due(now), "admission deadline");
                        assert!(endpoint.handler().errors.is_empty());
                        if let Some(handle) = endpoint.handler().ready {
                            endpoint.connections(now).run(handle, |access| {
                                let (_, mut conn) = access.expect("established native owner");
                                let local =
                                    conn.sender().open_handle(Direction::Bidi).expect("local stream");
                                let stream = conn
                                    .registry().resolve_send(local.local().id())
                                    .expect("local send direction");
                                assert!(matches!(
                                    conn.sender().try_send(
                                        stream,
                                        send::Buffer::Owned(Vec::with_capacity(64))
                                    ),
                                    SendOutcome::Accepted,
                                ));
                                assert_eq!(conn.view().send().resident(), 0);
                                let mut released = Vec::new();
                                conn.sender().try_reset(local, Code::ZERO, &mut Capture(&mut released))
                                    .expect("empty stream reset");
                                let (source, charge, cause) =
                                    released.first().expect("reset terminal evidence");
                                assert!(source.id() == stream.id());
                                assert!(matches!(cause, release::Cause::Reset));
                                assert!(charge.is_empty());

                                let next = conn.sender().open_bidi().expect("next local stream").send();
                                let parts = (
                                    send::Buffer::Owned(vec![1; 32]),
                                    Some(send::Buffer::Owned(vec![2; 32])),
                                    send::Boundary::More,
                                );
                                match conn.sender().try_admit(next, parts) {
                                    admit::Outcome::Admitted(admitted) => drop(admitted),
                                    _ => panic!("two-node unpublished admission"),
                                }
                                assert_eq!(conn.view().send().charge().wire_bytes, 0);
                                assert_eq!(conn.view().send().charge().segments, 0);
                                let parts = (
                                    send::Buffer::Owned(vec![1; 32]),
                                    Some(send::Buffer::Owned(vec![2; 32])),
                                    send::Boundary::More,
                                );
                                assert!(matches!(
                                    conn.sender().try_send(next, parts),
                                    SendOutcome::Accepted,
                                ));
                                assert_eq!(conn.view().send().charge().resident_bytes, 64);
                            });
                            let _ = turn.finish().expect("finish native admission turn");
                            break;
                        }
                    }
                    turn.wait((), Duration::from_millis(10))
                        .expect("native admission wait");
                }
                stop.fire().expect("shutdown");
                app.run(TIMEOUT).map(|_| ())
            })
            .expect("native retirement")
            .expect("admission application");
        },
        |native| native.expect("driver retirement"),
    );
    teardown
        .verify()
        .expect("native completion and cancellation");
}
