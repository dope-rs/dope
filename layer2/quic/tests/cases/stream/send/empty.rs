use crate::assert_live;
use crate::common::peer::udp::{self, recv};
use crate::common::suite::drive::{Step, WAIT, until};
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
use dope::core::{driver::route::Id, executor::session, io::datagram::payload::Len};
use dope_quic::{
    conn::stream::SendOutcome,
    errors::Code,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    stream::{release, send},
    wire::stream::Direction,
};
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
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
    let settings = retry::Events::layout::<false>(
        32,
        Len::try_from(input).expect("protected input admission"),
        plan.as_ref(),
    )
    .expect("driver resources");
    let socket = Socket::bind(retry::BIND).expect("peer socket");
    socket.nonblock(true);
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_drive(settings, |core, stop, [d0], seeds| {
            let (endpoint, timeout) = {
                let driver = core.driver();
                let timeout = driver
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(TIMEOUT)
                    .expect("native deadline");
                (
                    plan.bind(ReplyEvents::default(), driver, seeds.0, d0)
                        .expect("native endpoint"),
                    timeout,
                )
            };
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run(core, endpoint, TIMEOUT, |app| {
                    udp::send(&socket, remote, &initial).expect("Initial send");
                    let finish = loop {
                        let mut buffer = [0; 2048];
                        let finished = if let Some(wire) =
                            recv(&socket, remote, &mut buffer).expect("native handshake output")
                        {
                            let _ = peer
                                .receive(wire, &socket, remote, None)
                                .expect("peer handshake input");
                            match peer.finish(None) {
                                Err(packet::Error::NotDone) => None,
                                result => Some(result.expect("peer Finished")),
                            }
                        } else {
                            None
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
                    udp::send(&socket, remote, &finish).expect("Finished send");
                    until(app, (), WAIT, |Step(mut endpoint, step)| {
                        let now = step.now();
                        assert!(!timeout.is_due(now), "admission deadline");
                        assert!(endpoint.handler().errors.is_empty());
                        let handle = endpoint.handler().ready?;
                        assert_live(endpoint.connections(now), handle, |mut conn| {
                            let local = conn
                                .sender()
                                .open_handle(Direction::Bidi)
                                .expect("local stream");
                            let stream = conn
                                .registry()
                                .resolve_send(local.local().id())
                                .expect("local send direction");
                            assert!(matches!(
                                conn.sender()
                                    .try_send(stream, send::Buffer::Owned(Vec::with_capacity(64))),
                                SendOutcome::Accepted,
                            ));
                            assert_eq!(conn.view().send().resident(), 0);
                            let mut released = Vec::new();
                            conn.sender()
                                .try_reset(local, Code::ZERO, &mut Capture(&mut released))
                                .expect("empty stream reset");
                            let (source, charge, cause) =
                                released.first().expect("reset terminal evidence");
                            assert!(source.id() == stream.id());
                            assert!(matches!(cause, release::Cause::Reset));
                            assert!(charge.is_empty());
                        });
                        Some(())
                    })
                    .expect("native admission");
                    recovery::Teardown::try_finish(app, stop)
                })
                .expect("native retirement")
                .expect("admission application");
        })
        .expect("QUIC driver and receive retirement");
}
