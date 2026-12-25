use crate::{accept, short};
use dope::timer;
use dope_manifold::io;
use dope_sys::ring;
use dope_test::play;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<1024>(), ring::Depth::fixed::<2048>()];

fn poll<const D: usize>(t: &mut accept::Lab<'_, '_, accept::Kind<D>>, port: u32) -> timer::Span {
    t.net.at(port).done(play::What::Poll);
    t.pass()
}

/// `x` is answered
fn serve<const D: usize>(t: &mut accept::Lab<'_, '_, accept::Kind<D>>, slot: u32) {
    t.net.at(slot).bytes(b"x");
    t.pass();
    assert_eq!(t.net.at(slot).sent(1), b"x");
    t.pass();
}

/// somebody at a full door: of those who have been served, and rest for `SHUT`, the longest goes
#[test]
fn rests() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        for (at, slot) in (1..).zip([4, 3]) {
            t.time(at);
            serve(t, slot);
        }
        // their last answers may still be on the road
        assert_eq!(poll(t, 1), timer::Span::ms(1_001));
        assert!(t.work.host.ends.is_empty());
        t.time(4_900);
        assert_eq!(t.pass(), timer::Span::ms(102));
        t.time(5_002);
        t.pass();
        assert_eq!(t.work.host.ends, [(2, io::Cause::Spare)]);
        t.pass();
        accept::come(t, 4);
        poll(t, 1);
        assert_eq!(t.work.host.ends[1..], [(1, io::Cause::Spare)]);
        t.pass();
        accept::come(t, 3);
        // all three have come and not asked yet
        poll(t, 1);
        t.pass();
        assert_eq!(t.work.host.ends.len(), 2);
    });
}

/// a young one that rests since a moment: our end behind its answer, what it still says is dropped, never a reset
#[test]
fn slowly() {
    accept::run::<1>(16, |t| {
        t.pass();
        for slot in 2..=17 {
            t.time(u64::from(slot));
            accept::come(t, slot);
            serve(t, slot);
        }
        let old = t.net.log().len();
        poll(t, 1);
        assert_eq!(t.work.host.ends, [(14, io::Cause::Done)]);
        // one is enough while it goes
        t.pass();
        t.net.at(16).bytes(b"xyz");
        t.time(900);
        t.pass();
        assert_eq!(t.work.host.ends.len(), 1);
        assert!(!t.net.at(16).is_flying(play::What::Send), "not answered");
        t.net.at(16).bytes(b"");
        t.pass();
        t.pass();
        let log = t.net.log().split_off(old);
        let ends = [play::What::Shut, play::What::Close];
        assert!(ends.iter().all(|what| log.contains(what)), "{log:?}");
        let rude = [play::What::Reset, play::What::End];
        assert!(!log.iter().any(|what| rude.contains(what)), "{log:?}");
        assert!(t.net.at(16).is_flying(play::What::Accept));
    });
}

/// in a house of fewer than eight nobody who is busy goes; the worker looks again when somebody may stand still
#[test]
fn stays() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        for (slot, bytes) in [(2, b"t"), (3, b"w"), (4, b"?")] {
            t.net.at(slot).bytes(bytes);
        }
        t.pass();
        t.time(300);
        t.net.at(2).bytes(b"t");
        t.pass();
        assert_eq!(poll(t, 1), timer::Span::ms(1_001));
        for ms in [1_500, 5_000, 9_700] {
            t.time(ms);
            assert_eq!(t.pass().get(), (10_000 - ms).min(1_001));
            assert!(t.work.host.ends.is_empty(), "{ms}");
        }
        t.time(10_001);
        t.pass();
        assert_eq!(t.work.host.ends, [(2, io::Cause::Late)], "one is enough");
    });
}

/// still for `READ`: whatever it waits for, the longest first, behind those who rest so long
#[test]
fn still() {
    accept::run::<1>(4, |t| {
        accept::fill(t, 4);
        for (at, slot, bytes) in [(10, 5, b"w"), (20, 2, b"t"), (30, 4, b"w")] {
            t.time(at);
            serve(t, slot);
            t.net.at(slot).bytes(bytes);
            t.pass();
        }
        t.time(40);
        serve(t, 3);
        t.time(10_050);
        for (id, slot) in [(1, 3), (3, 5), (0, 2), (2, 4)] {
            poll(t, 1);
            let (gone, cause) = t.work.host.ends.last().expect("one goes");
            assert_eq!(*gone, id);
            use dope_sys::kernel::Error;
            let is_work = matches!(cause, io::Cause::Native(cause) if *cause == Error::ECONNRESET);
            assert_eq!(is_work, id > 1, "{cause:?}");
            t.pass();
            accept::come(t, slot);
        }
        assert_eq!(t.work.host.ends.len(), 4);
    });
}

/// nobody rests or stands still: the last eighth that came gives way, its oldest first
#[test]
fn young() {
    accept::run::<1>(16, |t| {
        t.pass();
        for slot in 2..=17 {
            t.time(u64::from(slot));
            accept::come(t, slot);
            t.net.at(slot).bytes(b"w");
            t.pass();
        }
        for (id, slot) in [(14, 16), (15, 17), (16, 16), (17, 17)] {
            t.time(id as u64 + 4);
            poll(t, 1);
            assert_eq!(t.work.host.ends.last().map(|end| end.0), Some(id));
            t.pass();
            accept::come(t, slot);
            t.net.at(slot).bytes(b"w");
            t.pass();
        }
        assert_eq!(t.work.host.ends.len(), 4);
    });
}

/// somebody waits at once behind each that is let in: twice as many go the next time
#[test]
fn crowd() {
    use crate::accept::ports;
    ports::<accept::Kind<1>, 1>(1024, DEPTH, [256], accept::PLENTY, |t| {
        accept::fill(t, 1024);
        t.time(20_000);
        let mut waves = Vec::new();
        for wave in 0..8 {
            t.time(20_000 + 5 * wave);
            let old = t.work.host.ends.len();
            poll(t, 1);
            waves.push(t.work.host.ends.len() - old);
            t.pass();
            for slot in 2..=1025 {
                if t.net.at(slot).is_flying(play::What::Accept) {
                    t.net.at(slot).come(None);
                }
            }
            t.pass();
        }
        assert_eq!(waves, [1, 2, 4, 8, 16, 32, 64, 64]);
        // a while without anybody
        t.pass();
        poll(t, 1);
        assert_eq!(t.work.host.ends.len(), 192);
    });
}

#[test]
fn oldest() {
    accept::run::<1>(200, |t| {
        t.pass();
        for slot in 2..=201 {
            t.time(u64::from(slot - 1));
            accept::come(t, slot);
        }
        t.time(20_000);
        for (i, id) in (0..=100).filter(|&id| id != 7).enumerate() {
            if i == 3 {
                t.net.at(9).bytes(b"r");
                t.pass();
            }
            poll(t, 1);
            assert_eq!(t.work.host.ends[i], (id, io::Cause::Spare));
            t.pass();
            accept::come(t, id as u32 + 2);
        }
    });
}

#[test]
fn stale() {
    accept::run::<1>(2, |t| {
        accept::fill(t, 2);
        t.time(11_000);
        t.net.at(3).bytes(b"");
        t.pass();
        accept::come(t, 3);
        poll(t, 1);
        assert_eq!(t.work.host.ends, [(1, io::Cause::Peer)]);
        assert!(t.net.at(1).is_flying(play::What::Poll));
    });
}

#[test]
fn saved() {
    for order in [0, 1] {
        accept::run::<1>(2, |t| {
            t.pass();
            accept::come(t, 2);
            t.time(100);
            accept::come(t, 3);
            t.time(11_000);
            t.net.turn(order);
            t.net.at(1).done(play::What::Poll);
            t.net.at(2).bytes(b"x");
            t.pass();
            assert_eq!(t.net.at(2).sent(1), b"x");
            assert_eq!(t.work.host.ends, [(1, io::Cause::Spare)]);
        });
    }
}

#[test]
fn doors() {
    accept::run::<3>(4, |t| {
        t.time(5_000);
        t.pass();
        assert_eq!(t.net.count(), 3);
        for (at, slot) in (5_001..).zip([4, 7, 5, 6]) {
            t.time(at);
            accept::come(t, slot);
        }
        assert!((1..=3).all(|s| t.net.at(s).is_flying(play::What::Poll)));
        t.time(17_000);
        t.net.at(3).done(play::What::Poll);
        poll(t, 2);
        t.pass();
        assert_eq!(
            t.work.host.ends,
            [(0, io::Cause::Spare), (1, io::Cause::Spare)]
        );
        accept::come(t, 7);
        accept::come(t, 4);
        assert_eq!(t.work.host.doors, [0, 0, 1, 2, 2, 1]);
    });
}

#[test]
fn quiet() {
    accept::run::<2>(3, |t| {
        t.pass();
        for s in [3, 5] {
            accept::come(t, s);
            t.net.at(s).bytes(b"w");
            t.pass();
        }
        poll(t, 1);
        accept::come(t, 4);
        assert_eq!(t.work.host.doors, [0, 0, 1]);
        assert!(t.work.host.ends.is_empty());
    });
}

#[test]
fn full() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        t.time(10_000);
        for _ in 0..2 {
            poll(t, 1);
            t.pass();
            let is_free = |slot: &u32| t.net.at(*slot).is_flying(play::What::Accept);
            let slot = (2..=4).find(is_free);
            accept::come(t, slot.expect("one has gone"));
        }
        assert_eq!(
            dope_test::Told::said(),
            ["warn all 3 connections are taken, one ends for each that comes"]
        );
    });
}

#[test]
fn room() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        for (slots, lines) in [([2, 3], 1), ([3, 2], 0)] {
            poll(t, 1);
            assert_eq!(dope_test::Told::said().len(), lines, "once a minute");
            for slot in slots {
                t.net.at(slot).bytes(b"");
                t.pass();
            }
            for _ in slots {
                let slot = (2..=4).find(|slot| t.net.at(*slot).is_flying(play::What::Accept));
                accept::come(t, slot.expect("room"));
            }
        }
        assert_eq!(t.work.host.doors.len(), 7);
        t.time(60_001);
        poll(t, 1);
        assert_eq!(dope_test::Told::said().len(), 1);
    });
}

/// stale dues wake the worker once, then it sleeps for ever
#[test]
fn wards() {
    accept::run::<1>(100, |t| {
        t.pass();
        for slot in 2..=101 {
            if slot == 66 {
                t.time(5000);
            }
            accept::come(t, slot);
            for says in [b"t", b"w"] {
                t.net.at(slot).bytes(says);
                t.pass();
            }
        }
        assert_eq!(t.pass(), timer::Span::ms(25_001));
        t.time(30_001);
        assert_eq!(t.pass(), timer::Span::NEVER);
        assert!(t.work.host.ends.is_empty());
    });
}

/// who is told to go has a page to end, another leaves first and the stranger has his row: then nobody waits any more
#[test]
fn idle() {
    accept::run::<1>(2, |t| {
        accept::fill(t, 2);
        t.net.at(2).bytes(b"b");
        t.pass();
        t.time(10_100);
        assert_eq!(poll(t, 1), timer::Span::ms(5_001));
        t.net.at(3).bytes(b"");
        t.pass();
        t.pass();
        assert!(t.net.at(3).is_flying(play::What::Accept));
        // the page has its own ten seconds
        t.time(15_101);
        assert_eq!(t.pass(), timer::Span::ms(4_999));
        t.time(20_100);
        t.pass();
        assert_eq!(t.pass(), timer::Span::NEVER);
    });
}

#[test]
fn unsaid() {
    accept::run::<1>(3, |t| {
        t.pass();
        dope_test::Told::left(true);
        assert_eq!(t.pass(), timer::Span::ms(100));
        dope_test::Told::left(false);
        assert_eq!(t.pass(), timer::Span::NEVER);
    });
}

#[test]
fn files() {
    accept::run::<1>(3, |t| {
        t.pass();
        for _ in 0..3 {
            use dope_test::Clock;
            use libc::EMFILE;
            t.net.at(2).fail(play::What::Accept, EMFILE);
            assert_eq!(t.pass(), timer::Span::ms(100));
            t.now = Clock::end(t.now, timer::Span::ms(101));
            t.pass();
        }
        accept::come(t, 2);
        assert_eq!(
            dope_test::Told::said(),
            [
                "warn cannot accept connections: Too many open files (os error 24)",
                "info accepts connections again",
            ]
        );
    });
}

/// who has been at rest for long goes before a page that waits for as long
#[test]
fn flood() {
    accept::run::<1>(1024, |t| {
        accept::fill(t, 1024);
        for slot in 2..=11 {
            t.net.at(slot).bytes(b"w");
        }
        t.time(1);
        for slot in 12..=1025 {
            serve(t, slot);
        }
        for round in 1..=3 {
            let start = round * 12_000;
            for n in 0..1014 {
                t.time(start + n);
                poll(t, 1);
                t.pass();
                let is_free = |slot: &u32| t.net.at(*slot).is_flying(play::What::Accept);
                let slot = (12..=1025).find(is_free);
                accept::come(t, slot.expect("one of those at rest"));
            }
            assert_eq!(t.work.host.ends.len() as u64, 1014 * round);
            t.time(start + 1014);
            for slot in 12..=1025 {
                serve(t, slot);
            }
        }
        assert!(t.work.host.ends.iter().all(|&(i, _)| i >= 10));
    });
}

#[test]
fn goodbye() {
    accept::run::<1>(1, |t| {
        accept::fill(t, 1);
        t.net.at(2).bytes(b"b");
        t.pass();
        t.time(10_000);
        poll(t, 1);
        assert_eq!(t.net.at(2).sent(1), b"b");
        t.pass();
        assert_eq!(t.net.at(2).sent(2), b"ye");
        t.pass();
        t.pass();
        assert!(t.net.at(2).is_flying(play::What::Accept));
        assert!(!t.net.log().contains(&play::What::Shut));
        assert_eq!(t.work.host.ends, [(0, io::Cause::Spare)]);
    });
}

#[test]
fn knock() {
    accept::run::<1>(3, |t| {
        t.pass();
        for slot in 2..=4 {
            t.time(u64::from(slot - 1) * 10_000);
            accept::come(t, slot);
        }
        t.time(3_670_000);
        t.pass();
        assert!(t.work.host.ends.is_empty());
        assert_eq!(
            t.net
                .log()
                .iter()
                .filter(|&&op| op == play::What::Poll)
                .count(),
            1
        );
        poll(t, 1);
        assert_eq!(t.work.host.ends, [(0, io::Cause::Spare)]);
        t.pass();
        accept::come(t, 2);
        assert!((2..=4).all(|s| t.net.at(s).is_flying(play::What::Recv)));
    });
}

#[test]
fn month() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        t.time(3000);
        assert_eq!(poll(t, 1), timer::Span::ms(1_001));
        for slot in 2..=4 {
            t.net.at(slot).bytes(b"r");
        }
        t.pass();
        let later = 30 * 86_400_000;
        t.time(later);
        t.pass();
        t.time(later + 10_000);
        t.pass();
        assert_eq!(t.work.host.ends.len(), 1);
    });
}

#[test]
fn leaves() {
    accept::run::<1>(6, |t| {
        accept::fill(t, 4);
        assert!(t.net.at(6).is_flying(play::What::Accept));
        for (slot, byte) in [(3, b"w"), (4, b"?"), (5, b"b")] {
            t.net.at(slot).bytes(byte);
        }
        t.pass();
        t.work.tell();
        t.pass();
        assert_eq!(t.work.host.ends, [(0, io::Cause::Spare)]);
        assert_eq!(t.net.at(5).sent(3), b"bye");
        t.pass();
        t.pass();
        assert!(!(2..=7).any(|s| t.net.at(s).is_flying(play::What::Accept)));
        assert_eq!(t.work.host.ends[1..], [(3, io::Cause::Spare)]);
        t.net.at(4).bytes(b"");
        t.pass();
        t.pass();
        assert_eq!(t.work.host.ends[2..], [(2, io::Cause::Peer)]);
        t.work.bell.wake(1).wake();
        t.pass();
        t.pass();
        assert_eq!(t.work.host.ends[3..], [(1, io::Cause::Spare)]);
        t.pass();
        assert_eq!(t.net.count(), 0);
        assert_eq!(*t.work.host.gauge.said.gone.borrow(), [0, 3, 2, 1]);
        assert_eq!(
            t.net
                .log()
                .iter()
                .filter(|&&op| op == play::What::Close)
                .count(),
            5
        );
    });
}

/// five at rest, the first the longest; five whose sends stand, the last the longest; five more, later
fn slow(t: &mut short::Game<'_, '_>) {
    for slot in 2..=6 {
        t.time(u64::from(slot));
        t.net.at(slot).bytes(b"x");
        t.pass();
        assert_eq!(t.net.at(slot).got(), b"x");
        t.pass();
    }
    for slot in (7..=11).rev() {
        t.time(u64::from(1011 - slot));
        short::slow(t, slot);
    }
    t.time(9_000);
    for slot in 12..=16 {
        short::slow(t, slot);
    }
    t.time(12_010);
}

fn replace(t: &mut short::Game<'_, '_>, slot: u32) {
    t.net.at(1).done(play::What::Poll);
    t.pass();
    assert_eq!(
        t.work.host.gauge.said.gone.borrow().last(),
        Some(&(slot - 2))
    );
    t.pass();
    accept::come(t, slot);
}

#[test]
fn rows() {
    short::run(15, 15, accept::PLENTY, |t| {
        slow(t);
        for slot in (2..=6).chain((7..=11).rev()) {
            replace(t, slot);
        }
        assert!((12..=16).all(|slot| t.net.at(slot).is_flying(play::What::Send)));
    });
}

/// a send that has moved is no longer the longest still
#[test]
fn changed() {
    short::run(15, 15, accept::PLENTY, |t| {
        slow(t);
        for slot in [2, 3, 4, 5, 6, 11] {
            replace(t, slot);
        }
        t.net.at(10).sent(1);
        t.pass();
        short::slow(t, 10);
        for slot in [9, 8, 7] {
            replace(t, slot);
        }
        t.time(22_100);
        t.net.at(1).done(play::What::Poll);
        t.pass();
        let last = t.work.host.gauge.said.gone.borrow().last().copied();
        assert!(last.is_some_and(|id| (10..=14).contains(&id)), "{last:?}");
    });
}

/// a goodbye that its peer does not take holds nobody up: after `SHUT` the next one is asked
#[test]
fn deaf() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        t.net.at(2).bytes(b"b");
        t.pass();
        t.time(20_000);
        assert_eq!(poll(t, 1), timer::Span::ms(5_001));
        assert!(t.net.at(2).is_flying(play::What::Send));
        t.time(25_001);
        t.pass();
        assert_eq!(t.work.host.ends, [(1, io::Cause::Spare)]);
    });
}

/// whose page goes on alone gives no place back: a second later the next one is asked, and he is not asked again
#[test]
fn alone() {
    short::run(16, 16, accept::PLENTY, |t| {
        let cut = |t: &short::Game<'_, '_>| {
            let log = t.net.log();
            log.iter().filter(|&&op| op == play::What::Reset).count()
        };
        for slot in 2..=17 {
            t.time(u64::from(slot));
            t.net.at(slot).bytes(b"o");
            t.pass();
        }
        t.net.at(1).done(play::What::Poll);
        t.pass();
        for count in 1..=16 {
            assert_eq!(cut(t), count);
            let sleeps = t.pass();
            assert_eq!(cut(t), count, "one at a time");
            assert!(sleeps <= timer::Span::ms(1_001), "{sleeps:?}");
            t.time(20 + 1_002 * count as u64);
            t.pass();
        }
        assert_eq!(cut(t), 16);
        assert!(t.work.host.ends.is_empty(), "their work goes on");
        t.work.host.wake.take().expect("the last one").wake();
        t.pass();
        t.pass();
        assert_eq!(t.work.host.ends.len(), 1);
        assert!((2..=17).any(|slot| t.net.at(slot).is_flying(play::What::Accept)));
    });
}
