use crate::common::{
    peer::udp,
    protocol, recovery,
    retry::BIND,
    suite::{
        mux::dispatch::Defer,
        peers::{
            cid,
            packet::{
                self, bytes,
                frames::{Frames, Item},
            },
        },
    },
};
use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::session::PROPAGATE,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, life::options::Options, stream::Event},
    errors::Code,
    proto::param,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    wire::stream,
};
use dope_test::harness::Executor;
use dope_test::harness::{observe::VecCellExt as _, peer::udp::Socket, scenario::TIMEOUT};
use std::rc::Rc;

#[test]
fn deferred_reset() {
    let (client, server, _) = protocol::configs::<0x3a, 8>().expect("TLS");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(1 << 20)
        .local_bidi(1 << 20)
        .remote_bidi(1 << 20)
        .bidi_count(3)
        .try_build()
        .expect("parameters");
    let mut peer = packet::Session::try_new(client, &params).expect("wire client");
    let initial = peer.initial().expect("Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        BIND,
        server,
        Options::try_from(params).expect("options"),
        protocol::DISPATCH,
    )
    .expect("server");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("claim")
        .apply_exact(Config::driver(settings::Datagram::fixed::<32, 2048>()))
        .expect("settings");
    let socket = Socket::bind(BIND).expect("peer socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    recovery::Teardown::new([Id::fixed::<0>()])
        .try_run(Executor(source, settings), |core| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(TIMEOUT)
                .expect("deadline");
            let defer = Defer::default();
            let state = Rc::clone(&defer.state);
            let endpoint = plan.bind(defer, core.driver()).expect("install");
            let remote = endpoint.local_addr();
            PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    let _ = cid::handshake(app, &mut peer, &socket, remote, &initial, deadline)
                        .expect("peer exchange");
                    while state.established.is_empty() {
                        cid::advance(app, deadline).expect("peer exchange");
                    }
                    let [handle] = <[_; 1]>::try_from(state.established.take())
                        .expect("one established connection");
                    let batch = [0x0b, 4, 1, b'a', 0x0b, 8, 1, b'b'];
                    udp::send(&socket, remote, &peer.packet(&batch).expect("two requests"))
                        .expect("send datagram");
                    let mut buffer = [0; 2048];
                    loop {
                        if let Some(wire) =
                            udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                            && let Some(short) = peer
                                .receive(wire, &socket, remote, None)
                                .expect("server flight")
                        {
                            let opened = peer.open(short).expect("response");
                            let mut replies = Vec::new();
                            for item in Frames::new(opened.body()) {
                                let frame = item.expect("native frame");
                                match frame {
                                    Item::Stream {
                                        id,
                                        offset,
                                        fin,
                                        data,
                                    } => {
                                        assert_eq!(offset, 0);
                                        assert!(fin);
                                        assert!(
                                            (id == 4 && data == b"a") || (id == 8 && data == b"b")
                                        );
                                        replies.push(id);
                                    }
                                    Item::Crypto { offset, data } => peer
                                        .crypto_data(Epoch::Application, offset, data)
                                        .expect("post-handshake TLS"),
                                    other => assert!(
                                        matches!(
                                            other,
                                            Item::Padding
                                                | Item::Ping
                                                | Item::Done
                                                | Item::Ack { .. }
                                                | Item::NewToken(_)
                                                | Item::NewCid { .. }
                                                | Item::MaxData(_)
                                                | Item::MaxStreamData { .. }
                                                | Item::MaxStreamsBidi(_)
                                                | Item::MaxStreamsUni(_)
                                        ),
                                        "{other:?}"
                                    ),
                                }
                            }
                            let ack = peer
                                .packet(&bytes::ack(opened.number().get()).expect("ACK number"))
                                .expect("response ACK");
                            udp::send(&socket, remote, &ack).expect("send datagram");
                            if !replies.is_empty() {
                                replies.sort_unstable();
                                assert_eq!(replies, [4, 8], "both responses in the same packet");
                                break;
                            }
                        }
                        cid::advance(app, deadline).expect("peer exchange");
                    }
                    let stream = stream::Id::ZERO;
                    udp::send(
                        &socket,
                        remote,
                        &peer.packet(b"\x0a\x00\x06leased").expect("STREAM"),
                    )
                    .expect("send datagram");
                    let key = loop {
                        let history = state.attempts.take();
                        let key = history.iter().find_map(|&(owner, event, key)| {
                            (owner == handle && event == Event::Readable { id: stream })
                                .then_some(key)
                                .flatten()
                        });
                        state.attempts.set(history);
                        if let Some(key) = key {
                            break key;
                        }
                        cid::advance(app, deadline).expect("peer exchange");
                    };
                    let code = Code::from_u8(0x5a);
                    udp::send(
                        &socket,
                        remote,
                        &peer
                            .packet(&[0x04, 0, 0x40, 0x5a, 6])
                            .expect("RESET_STREAM"),
                    )
                    .expect("send datagram");
                    loop {
                        let history = state.attempts.take();
                        let mut resets = history.iter().filter(|&&(owner, event, _)| {
                            owner == handle
                                && event
                                    == Event::Reset {
                                        id: stream,
                                        error_code: code,
                                    }
                        });
                        let first = resets.next().and_then(|r| r.2);
                        if let Some(second) = resets.next() {
                            assert_eq!(first, Some(key));
                            assert_eq!(second.2, Some(key));
                            assert!(resets.next().is_none());
                            break;
                        }
                        state.attempts.set(history);
                        cid::advance(app, deadline).expect("peer exchange");
                    }
                    assert!(!state.certificates.get());
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native retirement")
                .expect("application");
            assert!(state.error.borrow().is_none(), "{:?}", state.error.borrow());
        })
        .expect("driver retirement")
        .expect("receive reclaimed");
}
