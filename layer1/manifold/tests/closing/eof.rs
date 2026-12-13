use dope_test::turn::Reach as _;
use std::{net::Shutdown, rc::Rc, time::Duration};

use crate::common::{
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
        signals::{LocalGate, Progress as _},
    },
    turn,
};

#[test]
fn eof_on_data() {
    run::<false>();
    run::<true>();
}

fn run<const CONTROL: bool>() {
    let gates: [LocalGate; 4] = Default::default();
    let [ready, release, eof, finish] = gates.each_ref().map(LocalGate::handle);
    let wire = wire::Probe::new(Mode::EofOnData { control: CONTROL });
    let setup =
        Listener::<receive::Delivery<receive::Scoped, true, true>>::new::<1>(Default::default());
    setup
        .run::<Bundle<Tcp, Wire, Throughput>, _, _, _>(
            eof::Probe::<CONTROL> {
                wire: &wire,
                ready,
                release,
                eof,
                finish,
            },
            Rc::clone(&wire),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("connect peer");
                peer.write_all(b"x").expect("write request");
                let wait = Duration::from_millis(20);
                if !CONTROL {
                    case.reach(&ready, 1);
                    turn::TEST.try_pause(case, wait).expect("settle send");
                    let mut before = [0; 6];
                    peer.read_exact(&mut before).expect("read before replay");
                    assert_eq!(&before, b"before");
                    assert_eq!((ready.hits(), eof.hits(), wire.close.hits()), (1, 0, 0));

                    peer.shutdown(Shutdown::Write).expect("late native FIN");
                    turn::TEST.try_pause(case, wait).expect("settle late FIN");
                    assert_eq!((ready.hits(), eof.hits(), wire.close.hits()), (1, 0, 0));
                    assert_eq!(wire.eof_count(), 0);
                    release.hit();
                }
                case.reach(&eof, 1);
                if !CONTROL {
                    assert_eq!(ready.hits(), 2, "one replay");
                }
                turn::TEST.try_pause(case, wait).expect("flush output");
                let expected: &[u8] = if CONTROL { b"!" } else { b"after" };
                let mut bytes = [0; 5];
                let received = &mut bytes[..expected.len()];
                peer.read_exact(received).expect("read while held");
                assert_eq!(received, expected);
                assert_eq!(wire.close.hits(), 0);
                if CONTROL {
                    assert_eq!(wire.retired.hits(), 0);
                } else {
                    assert_eq!((eof.hits(), wire.eof_count()), (1, 0));
                }

                finish.hit();
                case.reach(&wire.retired, 1);
                assert!(Peer::try_read_all(&peer).expect("peer EOF").is_empty());
            },
        )
        .expect("listener lifecycle");
    assert_eq!((eof.hits(), wire.eof_count(), wire.close.hits()), (1, 0, 1));
    let events = wire.events.take();
    let [
        owner @ Event::Generation(..),
        trace @ ..,
        closing,
        Event::Close,
        Event::Retired,
    ] = events.as_slice()
    else {
        panic!("unexpected lifecycle {events:?}");
    };
    assert_eq!(closing, owner);
    if CONTROL {
        assert_eq!(wire.writes.get(), 1);
        assert!(
            matches!(trace,
                [Event::Chunk(x), wake, Event::Eof, Event::ControlPrepared, Event::ControlSent]
                if x == b"x" && wake == owner
            ),
            "{events:?}"
        );
    } else {
        assert!(
            matches!(trace,
                [Event::Deferred(x), Event::Chunk(replay), wake, Event::Eof]
                if x == b"x" && replay == x && wake == owner
            ),
            "{events:?}"
        );
    }
}
