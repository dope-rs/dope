pub mod common;

use common::manifold::listener::reached;

use std::{cell::Cell, rc::Rc};

use dope_manifold::network::connection::egress;
use dope_manifold::{
    app::{env::Bundle, receive},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::fibers;
use dope_test::harness::{
    peer::{self, Peer},
    signals::{Gate, Progress as _},
};
use o3::buffer::storage;

use crate::common::{
    manifold::listener::terminal::{
        Ingress, OWNED_REPLY, Observation, Probe,
        wire::{self, Event, Mode, Wire},
    },
    scenario::case::Listener,
};

#[test]
fn resumes_owned_plaintext() {
    let close = Gate::new();
    let retired = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(
        Rc::clone(&events),
        Mode::CleanOnEof { control: false },
    ));
    let setup = Listener::<receive::Coupled>::new::<1>(Default::default()).direct(0);
    let (logic, wiring) = (
        Probe {
            close: close.clone(),
            retired: retired.clone(),
            events: Rc::clone(&events),
            ingress: Ingress::Owned(Some(
                egress::NonEmpty::try_new(
                    storage::Shared::try_copy(OWNED_REPLY).expect("owned reply"),
                )
                .expect("nonempty owned reply"),
            )),
            observe: |event: Observation<'_>| assert!(matches!(event, Observation::Owned(Ok(())))),
        },
        Rc::clone(&wire),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    Peer::at(case.inspect().local_addr())
                        .with(
                            |stream| -> Result<_, peer::Error> {
                                stream.write_all(b"x")?;
                                let mut response = [0; OWNED_REPLY.len()];
                                stream.read_exact(&mut response)?;
                                Ok(response)
                            },
                            |peer| {
                                reached(fibers::TEST.try_wait(case, &close, 1), close.hits(), 1);
                                reached(
                                    fibers::TEST.try_wait(case, &retired, 1),
                                    retired.hits(),
                                    1,
                                );
                                assert_eq!(
                                    &peer.finish().expect("peer finish").expect("peer I/O"),
                                    OWNED_REPLY
                                );
                            },
                        )
                        .expect("peer");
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
    wire.check();
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"x".to_vec()),
                Event::Owned(Some(OWNED_REPLY.len())),
                Event::Eof,
                Event::Close,
                Event::Retired,
            ]
    );
}

#[test]
fn retires_plaintext() {
    let close = Gate::new();
    let retired = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(Rc::clone(&events), Mode::CleanOnData));
    let setup = Listener::<receive::Coupled>::new::<1>(Default::default());
    let (logic, wiring) = (
        Probe {
            close: close.clone(),
            retired: retired.clone(),
            events: events.clone(),
            ingress: Ingress::Reply,
            observe: |event: Observation<'_>| assert!(matches!(event, Observation::Write(Ok(())))),
        },
        Rc::clone(&wire),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    Peer::at(case.inspect().local_addr())
                        .exchange(b"terminal".to_vec(), |peer| {
                            reached(fibers::TEST.try_wait(case, &close, 1), close.hits(), 1);
                            reached(fibers::TEST.try_wait(case, &retired, 1), retired.hits(), 1);
                            assert!(
                                peer.finish()
                                    .expect("peer finish")
                                    .expect("peer I/O")
                                    .is_empty()
                            );
                        })
                        .expect("peer");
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
    wire.check();
    assert!(
        events.take().as_slice()
            == [
                Event::Chunk(b"terminal".to_vec()),
                Event::Eof,
                Event::Close,
                Event::Retired
            ]
    );
}
