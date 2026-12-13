use crate::assert_live;
use crate::common::peer::udp::{self, recv};
use crate::common::suite::drive::{Step, WAIT, try_deadline, until};
use dope_quic::conn::life::options::{self, Options};

use crate::common::retry;

use crate::common::{
    peer, recovery,
    suite::{
        mux::dispatch::ReplyEvents,
        owners::Capture,
        peers::{cid, packet},
    },
};
use dope::core::{driver::route::Id, executor::session, io::datagram::payload::Len};
use dope_quic::stream::send::{Batch, Buffer, admit::Outcome};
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
use o3::{depot::capacity::Count, mem::slot::Vacant};
use std::{mem::MaybeUninit, time::Duration};

#[test]
fn empty_owners() {
    let defaults = peer::Config::default()
        .try_build()
        .expect("original peer options");
    let (tls, mut peer) = cid::server(0x39, &defaults).expect("peer session");
    let initial = peer.initial().expect("client Initial");
    let mut options: options::Config = defaults.into();
    options.streams.max_send_bytes = 64;
    options.streams.max_send_resident = 64;
    options.streams.send_segments = 2;
    let options = Options::try_from(options).expect("original local send budgets");
    let plan = server::Plan::<0, receive::Copied>::new(
        retry::BIND,
        tls,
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
            let timeout = try_deadline(core.driver_ref(), TIMEOUT).expect("native deadline");
            let endpoint = plan
                .bind(ReplyEvents::default(), core.driver(), seeds.0, d0)
                .expect("native endpoint");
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
                                    .try_send(stream, Buffer::Owned(Vec::with_capacity(64))),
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

                            let next = conn.sender().open_bidi().expect("inline stream").send();
                            let empty = Buffer::inline(b"").expect("empty inline");
                            let mut storage = MaybeUninit::uninit();
                            let demand = empty
                                .demand(Vacant::new(&mut storage))
                                .expect("inline demand");
                            assert!(!demand.plan);
                            assert_eq!(demand.chunks, Count::EMPTY);
                            assert!(matches!(
                                conn.sender().try_submit(next, empty),
                                Outcome::Published
                            ));
                            assert_eq!(conn.view().send().charge().segments, 0);
                            let pair = (
                                Buffer::inline(b"a").expect("first byte"),
                                Some(Buffer::inline(b"b").expect("second byte")),
                                send::Boundary::More,
                            );
                            assert!(matches!(
                                conn.sender().try_submit(next, pair),
                                Outcome::Published
                            ));
                            assert_eq!(conn.view().send().charge().segments, 2);
                            conn.sender()
                                .reset(next, Code::ZERO, &mut ())
                                .expect("release both nodes");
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
