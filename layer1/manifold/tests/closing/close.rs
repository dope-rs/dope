use dope_test::turn::Reach as _;

use std::{net::Shutdown, time::Duration};

use crate::common::{
    manifold::{
        Pattern,
        listener::finish::close::{
            control,
            duplex::{Duplex, Fence, Flow, REPLY},
            script,
            wire::{BYE, Wire},
        },
    },
    scenario::case::Listener,
};
use dope_core::{dope_sys::thread, io::socket};
use dope_manifold::{app::env::Bundle, timing::Throughput};
use dope_net::tcp::Tcp;
use dope_runtime::process;
use dope_test::harness::{
    observe::Trace,
    peer::{self, Peer},
    signals::{LocalGate, Progress as _},
};
use dope_test::turn;

#[test]
fn flushes_after_plaintext() {
    let closed = LocalGate::new();
    let gate = closed.handle();
    let seen = Trace::new();
    let setup = Listener::new::<64>(Default::default());
    setup
        .run::<Bundle<Tcp, control::Control, Throughput>, _, _, _>(
            control::App {
                close: gate,
                received: &seen,
            },
            (),
            |case| {
                Peer::at(case.inspect().local_addr())
                    .exchange(b"REQ".to_vec(), |peer| {
                        case.reach(&gate, 1);
                        assert_eq!(
                            peer.finish()
                                .expect("finish client peer")
                                .expect("client peer failed"),
                            control::OUTPUT
                        );
                        assert_eq!(&*seen.values().expect("control observations"), b"REQ");
                        assert_eq!(gate.hits(), 1);
                    })
                    .expect("peer spawn failed");
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn fence_drains_first() {
    let closed = LocalGate::new();
    let gate = closed.handle();
    let setup = Listener::new::<64>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(Fence(gate), Wire::default(), |case| {
            Peer::at(case.inspect().local_addr())
                .with(
                    |stream| peer::Half::try_run(stream, b"REQ"),
                    |peer| {
                        case.reach(&gate, 1);
                        let response = peer.finish().expect("peer finish").expect("peer I/O");
                        assert_eq!(response.strip_suffix(BYE), Some(REPLY));
                    },
                )
                .expect("peer spawn failed");
        })
        .expect("listener lifecycle");
}

#[test]
fn write_half_keeps_receive() {
    let closed = LocalGate::new();
    let gate = closed.handle();
    let setup = Listener::new::<64>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(Duplex(gate), Wire::default(), |case| {
            Peer::at(case.inspect().local_addr())
                .with(
                    |stream| -> Result<Vec<u8>, Flow> {
                        stream.write_all(b"FIRST").map_err(Flow::First)?;
                        let mut response = Vec::new();
                        stream.read_to_end(&mut response).map_err(Flow::Read)?;
                        stream.write_all(b"SECOND").map_err(Flow::Second)?;
                        stream.shutdown(Shutdown::Write).map_err(Flow::Shutdown)?;
                        Ok(response)
                    },
                    |peer| {
                        case.reach(&gate, 1);
                        let response = peer.finish().expect("peer finish").expect("peer I/O");
                        assert_eq!(response.strip_suffix(BYE), Some(REPLY));
                        assert_eq!(gate.hits(), 1);
                    },
                )
                .expect("peer spawn failed");
        })
        .expect("listener lifecycle");
}

#[test]
fn drains_reply_and_eof() {
    for (payload, request) in [
        (Some(Pattern(12_000).bytes()), b"GET\n".as_slice()),
        (None, b"REQ".as_slice()),
    ] {
        let closed = LocalGate::new();
        let gate = closed.handle();
        let payload = payload.as_deref();
        let eof = payload.is_none();
        let faults = Trace::new();
        let setup = Listener::new::<64>(Default::default());
        setup
            .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
                script::App {
                    faults: &faults,
                    payload,
                    close: gate,
                    chunk: None,
                    timeout: None,
                    abandon: false,
                },
                Wire::default(),
                |case| {
                    Peer::at(case.inspect().local_addr())
                        .with(
                            |stream| -> Result<Vec<u8>, peer::Error> {
                                stream.write_all(request)?;
                                if eof {
                                    stream.shutdown(Shutdown::Write)?;
                                }
                                Peer::try_read_all(stream)
                            },
                            |peer| {
                                case.reach(&gate, 1);
                                let got = peer
                                    .finish()
                                    .expect("drain peer finish")
                                    .expect("drain peer I/O");
                                assert_eq!(
                                    got.strip_suffix(BYE),
                                    Some(payload.unwrap_or_default())
                                );
                                assert_eq!(gate.hits(), 1);
                            },
                        )
                        .expect("spawn drain peer");
                },
            )
            .expect("listener lifecycle");
        let observed = faults.values().expect("listener observations");
        assert!(observed.is_empty(), "{observed:?}");
    }
}

#[test]
fn quiesces_buffered_send() {
    let gates: [LocalGate; 2] = Default::default();
    let [chunk, close] = gates.each_ref().map(LocalGate::handle);
    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener bind");
    let addr = bound.local_addr();
    let mut spec = Listener::new::<64>(Default::default());
    spec.bound = Some(bound);
    let faults = Trace::new();
    let logic = script::App {
        faults: &faults,
        payload: None,
        close,
        chunk: Some(chunk),
        timeout: None,
        abandon: false,
    };
    let wire = Wire::default();
    let (progress, got) = thread::Join::scope(
        move || -> Result<Vec<u8>, peer::Error> {
            let stream = Peer::at(addr).try_read(Duration::from_secs(10))?;
            stream.write_all(b"REQ")?;
            Peer::try_read_all(&stream)
        },
        process::STACK,
        |join| {
            let result = spec
                .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(logic, wire, |app| {
                    turn::TEST.try_wait(app, &chunk, 1)
                })
                .expect("listener lifecycle");
            (result, join.finish())
        },
    )
    .expect("buffered peer start");

    let got = got.expect("buffered peer read");
    progress.expect("drive progress");
    assert_eq!(got, BYE);
    assert_eq!(close.hits(), 1);
    let observed = faults.values().expect("listener observations");
    assert!(observed.is_empty(), "{observed:?}");
}
