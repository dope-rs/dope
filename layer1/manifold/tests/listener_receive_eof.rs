pub mod common;

use std::{cell::Cell, net::Shutdown, rc::Rc, time::Duration};

use common::{
    manifold::listener::terminal::{
        Observation, eof,
        wire::{self, Event, Mode, Wire},
    },
    scenario::case::Listener,
};
use dope_manifold::{
    app::{env::Bundle, receive},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::{
    fibers::{self, Wait},
    harness::{
        GUARD,
        peer::Peer,
        signals::{Gate, Progress as _},
    },
};

#[test]
fn eof_holds_gated_tail() {
    let ready = Gate::new();
    let release = Gate::new();
    let eof = Gate::new();
    let close = Gate::new();
    let done = Gate::new();
    let end = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(
        Rc::clone(&events),
        Mode::EofOnData { control: false },
    ));
    let setup = Listener::<receive::Scoped<true>>::new::<1>(Default::default());
    let (logic, wiring) = (
        eof::Probe::<_, false> {
            ready: ready.clone(),
            release: release.clone(),
            eof: eof.clone(),
            finish: end.clone(),
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            observe: |event: Observation<'_>| {
                assert!(matches!(
                    event,
                    Observation::Deadline(Ok(()))
                        | Observation::Write(Ok(()))
                        | Observation::Replay
                ))
            },
        },
        Rc::clone(&wire),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_read(GUARD)
                        .expect("connect peer");
                    peer.write_all(b"x").expect("write request");
                    assert_eq!(
                        fibers::TEST
                            .try_wait(case, &ready, 1)
                            .expect("initial scoped input"),
                        Wait::Reached,
                        "initial scoped input"
                    );
                    fibers::TEST
                        .try_pause(case, Duration::from_millis(20))
                        .expect("settle pending send");
                    let mut before = [0; 6];
                    peer.read_exact(&mut before).expect("read before replay");
                    assert_eq!(&before, b"before");
                    assert_eq!(ready.hits(), 1, "application gate must hold the tail");
                    assert_eq!(eof.hits(), 0, "pending plaintext must precede EOF");
                    assert_eq!(close.hits(), 0);

                    peer.shutdown(Shutdown::Write).expect("late native FIN");
                    fibers::TEST
                        .try_pause(case, Duration::from_millis(20))
                        .expect("settle late FIN");
                    assert_eq!(
                        eof.hits(),
                        0,
                        "late control must preserve the plaintext tail"
                    );
                    assert_eq!(wire.eof_count(), 0, "authenticated EOF owns classification");
                    assert_eq!(ready.hits(), 1, "late FIN must preserve the input gate");
                    assert_eq!(close.hits(), 0);

                    release.hit();
                    assert_eq!(
                        fibers::TEST
                            .try_wait(case, &eof, 1)
                            .expect("EOF after tail replay"),
                        Wait::Reached,
                        "EOF after tail replay"
                    );
                    assert_eq!(ready.hits(), 2, "one release must replay the tail once");
                    fibers::TEST
                        .try_pause(case, Duration::from_millis(20))
                        .expect("settle live output");
                    let mut after = [0; 5];
                    peer.read_exact(&mut after).expect("read after EOF");
                    assert_eq!(&after, b"after");
                    assert_eq!(eof.hits(), 1);
                    assert_eq!(wire.eof_count(), 0);
                    assert_eq!(close.hits(), 0, "Hold preserves the write direction");

                    end.hit();
                    assert_eq!(
                        fibers::TEST
                            .try_wait(case, &close, 1)
                            .expect("explicit application close"),
                        Wait::Reached,
                        "explicit application close"
                    );
                    assert_eq!(
                        fibers::TEST
                            .try_wait(case, &done, 1)
                            .expect("native retirement"),
                        Wait::Reached,
                        "native retirement"
                    );
                    assert!(
                        Peer::try_read_all(&peer)
                            .expect("explicit close")
                            .is_empty()
                    );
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
    assert!(wire.writes.take().iter().all(Result::is_ok));
    assert_eq!(eof.hits(), 1);
    assert_eq!(wire.eof_count(), 0);
    assert_eq!(close.hits(), 1);
    let events = events.take();
    let mut owners = events.iter().filter_map(|event| match event {
        Event::Generation(lane, epoch) => Some((*lane, *epoch)),
        _ => None,
    });
    let owner = owners.next().expect("retained generation");
    assert!(owners.eq([owner; 2]));
    assert!(
        events
            .into_iter()
            .filter(|event| !matches!(event, Event::Generation(_, _)))
            .eq([
                Event::Deferred(b"x".to_vec()),
                Event::Chunk(b"x".to_vec()),
                Event::Eof,
                Event::Close,
                Event::Retired,
            ])
    );
}

#[test]
fn eof_flushes_control() {
    let eof = Gate::new();
    let close = Gate::new();
    let done = Gate::new();
    let end = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let wire = Rc::new(wire::Probe::new(
        Rc::clone(&events),
        Mode::EofOnData { control: true },
    ));
    let setup = Listener::<receive::Scoped<true>>::new::<1>(Default::default());
    let (logic, wiring) = (
        eof::Probe::<_, true> {
            ready: Gate::new(),
            release: Gate::new(),
            eof: eof.clone(),
            finish: end.clone(),
            close: close.clone(),
            retired: done.clone(),
            events: Rc::clone(&events),
            observe: |event: Observation<'_>| {
                assert!(
                    matches!(event, Observation::Deadline(Ok(())) | Observation::Replay),
                    "wire control must not rely on application writes"
                );
            },
        },
        Rc::clone(&wire),
    );
    {
        let reports = setup
            .try_run::<Bundle<Tcp, Wire, Throughput>, _, _>(
                logic,
                wiring,
                |case| {
                    let peer = Peer::at(case.inspect().local_addr())
                        .try_read(GUARD)
                        .expect("connect peer");
                    peer.write_all(b"x").expect("write request");
                    assert_eq!(
                        fibers::TEST.try_wait(case, &eof, 1).expect("wire EOF"),
                        Wait::Reached
                    );
                    fibers::TEST
                        .try_pause(case, Duration::from_millis(20))
                        .expect("flush wire control");
                    let mut control = [0; 1];
                    peer.read_exact(&mut control).expect("control while Hold");
                    assert_eq!(&control, b"!");
                    assert_eq!(close.hits(), 0, "control must precede explicit close");
                    assert_eq!(done.hits(), 0);
                    end.hit();
                    assert_eq!(
                        fibers::TEST.try_wait(case, &done, 1).expect("retirement"),
                        Wait::Reached
                    );
                    assert!(Peer::try_read_all(&peer).expect("peer EOF").is_empty());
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
    assert!(matches!(wire.writes.take().as_slice(), [Ok(())]));
    assert_eq!(wire.eof_count(), 0);
    assert_eq!(eof.hits(), 1);
    assert_eq!(close.hits(), 1);
    assert!(
        events
            .take()
            .into_iter()
            .filter(|event| !matches!(event, Event::Generation(_, _)))
            .eq([
                Event::Chunk(b"x".to_vec()),
                Event::Eof,
                Event::ControlPrepared,
                Event::ControlSent,
                Event::Close,
                Event::Retired,
            ])
    );
}
