pub mod common;

use dope_test::turn::Reach as _;
use std::{net::Shutdown, rc::Rc, time::Duration};

use common::{
    manifold::listener::terminal::{
        eof,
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
    harness::{
        GUARD,
        peer::Peer,
        signals::{Gate, Progress as _},
    },
    turn,
};

#[test]
fn eof_holds_gated_tail() {
    let ready = Gate::new();
    let release = Gate::new();
    let eof = Gate::new();
    let end = Gate::new();
    let wire = wire::Probe::new(Mode::EofOnData { control: false });
    let setup =
        Listener::<receive::Delivery<receive::Scoped, true, true>>::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            eof::Probe::<false> {
                wire: &wire,
                ready: &ready,
                release: &release,
                eof: &eof,
                finish: &end,
            },
            Rc::clone(&wire),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("connect peer");
                peer.write_all(b"x").expect("write request");
                case.reach(&ready, 1);
                turn::TEST
                    .try_pause(case, Duration::from_millis(20))
                    .expect("settle pending send");
                let mut before = [0; 6];
                peer.read_exact(&mut before).expect("read before replay");
                assert_eq!(&before, b"before");
                assert_eq!(ready.hits(), 1, "application gate must hold the tail");
                assert_eq!(eof.hits(), 0, "pending plaintext must precede EOF");
                assert_eq!(wire.close.hits(), 0);

                peer.shutdown(Shutdown::Write).expect("late native FIN");
                turn::TEST
                    .try_pause(case, Duration::from_millis(20))
                    .expect("settle late FIN");
                assert_eq!(
                    eof.hits(),
                    0,
                    "late control must preserve the plaintext tail"
                );
                assert_eq!(wire.eof_count(), 0, "authenticated EOF owns classification");
                assert_eq!(ready.hits(), 1, "late FIN must preserve the input gate");
                assert_eq!(wire.close.hits(), 0);

                release.hit();
                case.reach(&eof, 1);
                assert_eq!(ready.hits(), 2, "one release must replay the tail once");
                turn::TEST
                    .try_pause(case, Duration::from_millis(20))
                    .expect("settle live output");
                let mut after = [0; 5];
                peer.read_exact(&mut after).expect("read after EOF");
                assert_eq!(&after, b"after");
                assert_eq!(eof.hits(), 1);
                assert_eq!(wire.eof_count(), 0);
                assert_eq!(wire.close.hits(), 0, "Hold preserves the write direction");

                end.hit();
                case.reach(&wire.close, 1);
                case.reach(&wire.retired, 1);
                assert!(
                    Peer::try_read_all(&peer)
                        .expect("explicit close")
                        .is_empty()
                );
            },
        )
        .expect("listener lifecycle");
    assert_eq!(eof.hits(), 1);
    assert_eq!(wire.eof_count(), 0);
    assert_eq!(wire.close.hits(), 1);
    let events = wire.events.take();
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
    let end = Gate::new();
    let wire = wire::Probe::new(Mode::EofOnData { control: true });
    let setup =
        Listener::<receive::Delivery<receive::Scoped, true, true>>::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            eof::Probe::<true> {
                wire: &wire,
                ready: &Gate::new(),
                release: &Gate::new(),
                eof: &eof,
                finish: &end,
            },
            Rc::clone(&wire),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("connect peer");
                peer.write_all(b"x").expect("write request");
                case.reach(&eof, 1);
                turn::TEST
                    .try_pause(case, Duration::from_millis(20))
                    .expect("flush wire control");
                let mut control = [0; 1];
                peer.read_exact(&mut control).expect("control while Hold");
                assert_eq!(&control, b"!");
                assert_eq!(wire.close.hits(), 0, "control must precede explicit close");
                assert_eq!(wire.retired.hits(), 0);
                end.hit();
                case.reach(&wire.retired, 1);
                assert!(Peer::try_read_all(&peer).expect("peer EOF").is_empty());
            },
        )
        .expect("listener lifecycle");
    assert_eq!(wire.writes.get(), 1);
    assert_eq!(wire.eof_count(), 0);
    assert_eq!(eof.hits(), 1);
    assert_eq!(wire.close.hits(), 1);
    assert!(
        wire.events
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
