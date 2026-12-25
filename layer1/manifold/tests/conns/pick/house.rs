//! a house with fewer seats than rows: who works has a seat, who rests has none, who finds none stands
use crate::{common, pick};
use dope_test::play;

type Kind<const R: u32> = common::Pick<pick::Line, R, 4>;
type Game<'r, 'd, const R: u32> = common::Game<'r, 'd, Kind<R>>;

/// `seats` when all rows are taken, and as much to lend as `pool`
fn run<const R: u32>(seats: u32, pool: u64, test: impl for<'r, 'd> FnOnce(&mut Game<'r, 'd, R>)) {
    let house = common::house(R, seats);
    common::among::<play::Enter, Kind<R>, _>((R, pool, house), pick::DEPTH, |t| {
        for row in 0..R {
            t.peer(row).come(None);
            t.lab.calm();
            play::Queue(t.peer(row)).begin();
        }
        test(t);
    });
}

/// while there is a seat for each who is here nobody is asked for his; who wants to come in then has one of theirs
#[test]
fn doors() {
    use crate::common::{ROW, SEAT};
    // room for four with their seats, and for forty without
    let house = common::house(40, 4);
    let most = (house.size - 4 * u64::from(SEAT)) / u64::from(ROW + SEAT);
    common::among::<play::Enter, Kind<40>, _>((40, 0, house), pick::DEPTH, |t| {
        for row in 0..40 {
            t.peer(row).come(None);
            t.lab.calm();
            play::Queue(t.peer(row)).begin();
            t.peer(row).say(b"hello\n");
            t.lab.calm();
            play::Queue(t.peer(row)).takes(0);
            assert_eq!(t.peer(row).got(), b"hello\n", "{row}");
            let is_asked = t.lab.net.log().contains(&play::What::Untaken);
            assert!(!is_asked || u64::from(row) + 1 >= most, "{row} of {most}");
        }
        assert!(t.lab.net.log().contains(&play::What::Untaken));
        for row in 0..40 {
            t.peer(row).say(b"again\n");
            t.lab.calm();
            play::Queue(t.peer(row)).takes(0);
            assert_eq!(t.peer(row).got(), b"again\n", "{row}");
        }
        assert!(t.gauge.said.gone.borrow().is_empty());
    });
}

/// the next one stands at the door as soon as it asks, and nobody inside speaks again: who gives his seat back calls him in
#[test]
fn given() {
    for seats in 2..16 {
        let house = common::house(16, seats);
        common::among::<play::Enter, Kind<16>, _>((16, 0, house), pick::DEPTH, |t| {
            let (mut came, mut ms) = (0, 0);
            loop {
                let rest = t.lab.pass();
                let port = t.lab.net.at(1);
                let row = (0..16).find(|&row| t.peer(row).is_flying(play::What::Accept));
                if port.is_flying(play::What::Poll) {
                    port.done(play::What::Poll);
                } else if let Some(row) = row {
                    t.peer(row).come(None);
                    play::Queue(t.peer(row)).begin();
                    came += 1;
                } else if t.lab.is_quiet() {
                    use dope::timer::Span;
                    if rest > Span::ms(1000) {
                        break;
                    }
                    ms += rest.get();
                    t.lab.time(ms);
                }
            }
            assert_eq!(came, 16, "the door sleeps, {seats} seats");
        });
    }
}

/// all ask at once, again and again: each is answered, a few in a pass, and nobody has to go
#[test]
fn crowd() {
    run::<40>(4, 0, |t| {
        for turn in 0..5 {
            for row in 0..40 {
                t.peer(row).say(&[b'A' + row as u8 % 20, b'\n']);
            }
            let turns = t.lab.work.host.0.turns;
            let mut passes = 0;
            while t.lab.work.host.0.turns != turns + 40 {
                t.lab.pass();
                passes += 1;
                assert!(passes < 200, "{turn}");
                for row in 0..40 {
                    play::Queue(t.peer(row)).takes(0);
                }
            }
            for row in 0..40 {
                assert_eq!(
                    t.peer(row).got(),
                    [b'A' + row as u8 % 20, b'\n'],
                    "{turn} {row}"
                );
            }
        }
        assert!(t.gauge.said.gone.borrow().is_empty());
        assert_eq!(t.lab.work.host.0.turns, 200);
    });
}

/// who has not taken his answer keeps his seat; while somebody stands he has a second for it, and then he goes
#[test]
fn mute() {
    run::<6>(2, 0, |t| {
        for row in 0..2 {
            t.peer(row).say(b"mute\n");
        }
        t.lab.calm();
        for row in 2..6 {
            t.peer(row).say(b"guest\n");
        }
        for ms in 0..10 {
            t.lab.time(ms * 100);
            t.lab.calm();
            assert!(t.gauge.said.gone.borrow().is_empty(), "{ms}");
        }
        for ms in 10..16 {
            t.lab.time(ms * 100);
            t.lab.calm();
            for row in 2..6 {
                play::Queue(t.peer(row)).takes(0);
            }
        }
        let mut gone = t.gauge.said.gone.borrow().clone();
        gone.sort_unstable();
        assert_eq!(gone, [0, 1]);
        for row in 2..6 {
            assert_eq!(t.peer(row).got(), b"guest\n", "{row}");
        }
    });
}

/// who ends his side while his question stands is answered when he has a seat, as any other
#[test]
fn halves() {
    run::<3>(2, 0, |t| {
        t.peer(0).say(b"mute\n");
        t.peer(1).say(b"?A!\n");
        t.lab.calm();
        // a bell stands before his question, and has the second seat behind it
        t.lab.work.host.0.wakes[0].wake();
        t.lab.pass();
        t.peer(2).say(b"guest\n");
        for ms in 0..9 {
            t.lab.time(ms * 100);
            t.lab.calm();
            if ms == 3 {
                assert_eq!(play::Queue(t.peer(2)).unread(), 0);
                t.peer(2).hush();
            }
            assert_eq!(play::Queue(t.peer(2)).held().0, 0, "{ms}");
        }
        assert_ne!(play::Queue(t.peer(0)).held().0, 0);
        assert_ne!(play::Queue(t.peer(1)).held().0, 0);
        assert!(t.gauge.said.gone.borrow().is_empty());
        for ms in 9..20 {
            for row in 0..3 {
                play::Queue(t.peer(row)).takes(0);
            }
            t.lab.time(ms * 100);
            t.lab.calm();
        }
        assert_eq!(t.peer(2).got(), b"guest\n");
        assert_eq!(*t.gauge.said.gone.borrow(), [2]);
    });
}

/// who is at rest and has stood once is here as long as anybody at rest: the time in the line is not his
#[test]
fn rests() {
    run::<6>(2, 0, |t| {
        // the first two take nothing, so the others stand
        for row in 0..5 {
            t.peer(row).say(b"mute\n");
        }
        for ms in 0..30 {
            t.lab.time(ms * 100);
            t.lab.calm();
            for row in 2..5 {
                play::Queue(t.peer(row)).takes(0);
            }
        }
        for row in 2..5 {
            assert_eq!(t.peer(row).got(), b"mute\n");
        }
        // `IDLE` is a minute, `READ` ten seconds
        for ms in 30..600 {
            t.lab.time(ms * 100);
            t.lab.calm();
        }
        let gone = t.gauge.said.gone.borrow().clone();
        assert!(gone.iter().all(|row| *row < 2), "{gone:?}");
        t.peer(2).say(b"still here\n");
        t.lab.calm();
        assert_eq!(t.peer(2).got(), b"still here\n");
    });
}

/// a page that has something to say to all who listen: they hear it in turn, and nobody is forgotten
#[test]
fn rings() {
    run::<30>(3, 0, |t| {
        for row in 0..30 {
            t.peer(row).say(&[b'?', b'A', 32 + row as u8, b'\n']);
            for _ in 0..4 {
                t.lab.pass();
            }
        }
        assert_eq!(t.lab.work.host.0.wakes.len(), 30);
        for wake in &t.lab.work.host.0.wakes {
            wake.wake();
        }
        let mut passes = 0;
        while t.lab.work.host.0.order.len() != 30 {
            t.lab.pass();
            passes += 1;
            assert!(passes < 100, "{:?}", t.lab.work.host.0.order);
            for row in 0..30 {
                play::Queue(t.peer(row)).takes(0);
            }
        }
        for row in 0..30 {
            let id = 6532 + row;
            assert_eq!(t.peer(row).got(), id.to_le_bytes(), "{row}");
        }
    });
}

/// a pool that has enough gives the seats that a crowd lacks, and has them back behind it
#[test]
fn gifts() {
    run::<40>(4, 100_000, |t| {
        for row in 0..40 {
            t.peer(row).say(b"silent\n");
        }
        for _ in 0..20 {
            t.lab.calm();
        }
        let held = (0..40)
            .filter(|&row| play::Queue(t.peer(row)).held().0 != 0)
            .count();
        assert_eq!(held, 40, "nobody waits for a peer who takes nothing");
        for row in 0..40 {
            play::Queue(t.peer(row)).takes(0);
            t.peer(row).say(b"again\n");
        }
        for _ in 0..40 {
            t.lab.calm();
            for row in 0..40 {
                play::Queue(t.peer(row)).takes(0);
            }
        }
        for row in 0..40 {
            assert_eq!(t.peer(row).got(), b"silent\nagain\n", "{row}");
        }
        assert!(t.gauge.said.gone.borrow().is_empty());
    });
}
