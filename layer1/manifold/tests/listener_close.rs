use dope_core::executor::{Build as _, session::Session};
pub mod common;

use std::{net::Shutdown, rc::Rc, time::Duration};

use common::manifold::client;
use common::{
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
use dope_core::{
    driver::route::{FrameworkTag, KeyTag, Tag, kind},
    io::socket,
    platform::thread,
};
use dope_manifold::{app::env::Bundle, network::listener, timing::Throughput};
use dope_net::tcp::Tcp;
use dope_runtime::process;
use dope_test::harness::{
    observe::Trace,
    peer::{self, Peer},
    signals::{Gate, Progress as _},
};
use dope_test::{fibers, reclaim::Reports};

#[test]
fn flushes_after_plaintext() {
    let gate = Gate::new();
    let seen = Rc::new(Trace::new());
    let setup = Listener::new::<64>(Default::default());
    let (logic, wiring) = (
        control::App {
            close: gate.clone(),
            received: seen.clone(),
        },
        (),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, control::Control, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    Peer::at(case.inspect().local_addr())
                        .exchange(b"REQ".to_vec(), |peer| {
                            fibers::TEST.try_wait(case, &gate, 1).expect("drive progress");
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
}

#[test]
fn fence_drains_first() {
    let gate = Gate::new();
    let setup = Listener::new::<64>(Default::default());
    let (logic, wiring) = (
        Fence {
            close: gate.clone(),
        },
        Wire::default(),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    Peer::at(case.inspect().local_addr())
                        .with(
                            |stream| peer::Half::try_run(stream, b"REQ"),
                            |peer| {
                                fibers::TEST.try_wait(case, &gate, 1).expect("drive progress");
                                let mut expected = REPLY.to_vec();
                                expected.extend_from_slice(BYE);
                                assert_eq!(
                                    peer.finish()
                                        .expect("finish client peer")
                                        .expect("client peer failed"),
                                    expected
                                );
                            },
                        )
                        .expect("peer spawn failed");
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
}

#[test]
fn write_half_keeps_receive() {
    let gate = Gate::new();
    let setup = Listener::new::<64>(Default::default());
    let (logic, wiring) = (
        Duplex {
            close: gate.clone(),
        },
        Wire::default(),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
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
                                fibers::TEST.try_wait(case, &gate, 1).expect("drive progress");
                                let mut expected = REPLY.to_vec();
                                expected.extend_from_slice(BYE);
                                let response =
                                    peer.finish().expect("peer finish").expect("peer I/O");
                                assert_eq!(response, expected);
                                assert_eq!(gate.hits(), 1);
                            },
                        )
                        .expect("peer spawn failed");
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
}

#[test]
fn drains_reply_and_eof() {
    for (payload, request, eof) in [
        (Some(Pattern(12_000).bytes()), b"GET\n".as_slice(), false),
        (None, b"REQ".as_slice(), true),
    ] {
        let gate = Gate::new();
        let faults = Trace::new();
        let setup = Listener::new::<64>(Default::default());
        let (logic, wiring) = (
            script::App {
                faults: &faults,
                payload: payload.clone(),
                close: gate.clone(),
                chunk: None,
                timeout: None,
                abandon: false,
            },
            Wire::default(),
        );
        {
            let reports = setup
                .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                    logic,
                    wiring,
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
                                    fibers::TEST.try_wait(case, &gate, 1).expect("drive progress");
                                    let got = peer
                                        .finish()
                                        .expect("drain peer finish")
                                        .expect("drain peer I/O");
                                    let mut expected = payload.unwrap_or_default();
                                    expected.extend_from_slice(BYE);
                                    assert_eq!(got, expected);
                                    assert_eq!(gate.hits(), 1);
                                },
                            )
                            .expect("spawn drain peer");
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
        let observed = faults.values().expect("listener observations");
        assert!(observed.is_empty(), "{observed:?}");
    }
}

#[test]
fn quiesces_buffered_send() {
    let chunk = Gate::new();
    let close = Gate::new();
    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener bind");
    let addr = bound.local_addr();
    let mut spec = Listener::new::<64>(Default::default());
    spec.bound = Some(bound);
    let faults = Trace::new();
    let logic = script::App {
        faults: &faults,
        payload: None,
        close: close.clone(),
        chunk: Some(chunk.clone()),
        timeout: None,
        abandon: false,
    };
    let wire = Wire::default();
    let config = spec
        .settings::<KeyTag<0>, Bundle<Tcp, Wire, Throughput>>()
        .expect("listener layout");
    let (progress, got) = thread::raw::scope(
        move || -> Result<Vec<u8>, peer::Error> {
            let stream = Peer::at(addr).try_read(Duration::from_secs(10))?;
            stream.write_all(b"REQ")?;
            Peer::try_read_all(&stream)
        },
        process::STACK,
        |join| {
            let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
            let result = ().run(
                config,
                (),
                (),
                &mut reports,
                |(), _, core| {
                    let watch = listener::Watch::new();
                    let native = spec
                        .try_build::<KeyTag<0>, _, Bundle<Tcp, Wire, Throughput>, _>(
                            logic,
                            wire,
                            &watch,
                            core.driver(),
                        )
                        .expect("native preparation");
                    Session::run_for(core, native, Duration::from_secs(2), |app| {
                        fibers::TEST.try_wait(app, &chunk, 1)
                    })
                    .expect("application lifecycle")
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(matches!(reports.events(), Ok([])), "{reports:?}");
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
