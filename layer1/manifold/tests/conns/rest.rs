use crate::{accept, short};
use dope::timer;
use dope_manifold::io;
use dope_test::play;

fn poll<const D: usize>(t: &mut accept::Lab<'_, '_, accept::Kind<D>>, port: u32) -> timer::Span {
    t.net.at(port).done(play::What::Poll);
    t.pass()
}

#[test]
fn young() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        t.time(3000);
        assert_eq!(poll(t, 1), timer::Span::ms(7000));
        assert!(t.work.host.ends.is_empty());
        t.time(10_000);
        t.pass();
        assert_eq!(t.work.host.ends, [(0, io::Cause::Spare)]);
    });
}

#[test]
fn stays() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        t.net.at(2).bytes(b"t");
        t.net.at(3).bytes(b"t");
        t.net.at(4).bytes(b"w");
        t.pass();
        assert_eq!(poll(t, 1), timer::Span::ms(10_000));
        for i in 1..=1000 {
            t.time(i);
            assert_eq!(t.pass().get(), 10_000 - i);
        }
        t.work.bell.wake(2).wake();
        t.pass();
        t.time(10_000);
        assert_eq!(t.pass(), timer::Span::ms(1000));
        assert!(t.work.host.ends.is_empty());
        t.time(11_000);
        t.pass();
        assert_eq!(t.work.host.ends, [(2, io::Cause::Spare)]);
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
        for slot in 2..=3 {
            poll(t, 1);
            t.pass();
            accept::come(t, slot);
        }
        assert_eq!(
            dope_test::Told::said(),
            ["warn all 3 connections are taken, a new one waits until one is free"]
        );
    });
}

#[test]
fn room() {
    accept::run::<1>(3, |t| {
        accept::fill(t, 3);
        for slots in [[2, 3], [3, 2]] {
            poll(t, 1);
            assert_eq!(dope_test::Told::said().len(), 1);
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

#[test]
fn flood() {
    accept::run::<1>(1024, |t| {
        accept::fill(t, 1024);
        for slot in 2..=11 {
            t.net.at(slot).bytes(b"w");
        }
        t.pass();
        poll(t, 1);
        for n in 1..=10 {
            t.time(n * 10_000);
            let before = t.work.host.ends.len();
            for slot in 12..=1025 {
                if slot != 12 {
                    t.net.at(1).done(play::What::Poll);
                }
                t.pass();
                t.pass();
                accept::come(t, slot);
            }
            assert_eq!(t.work.host.ends.len() - before, 1014);
            assert_eq!(poll(t, 1), timer::Span::ms(10_000));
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
        assert_eq!(poll(t, 1), timer::Span::ms(7000));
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

fn slow(t: &mut short::Game<'_, '_>) {
    for slot in (7..=11).rev() {
        t.time(u64::from(1011 - slot));
        short::slow(t, slot);
    }
    t.time(9000);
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

fn older(t: &mut short::Game<'_, '_>) {
    t.time(19_500);
    for slot in 2..=6 {
        replace(t, slot);
    }
    assert!((12..=16).all(|s| t.net.at(s).is_flying(play::What::Send)));
}

#[test]
fn rows() {
    short::run(15, 15, |t| {
        slow(t);
        for slot in (7..=11).rev() {
            replace(t, slot);
        }
        older(t);
    });
}

#[test]
fn changed() {
    short::run(15, 15, |t| {
        slow(t);
        replace(t, 11);
        t.net.at(10).sent(1);
        t.pass();
        short::slow(t, 10);
        for slot in (7..=9).rev() {
            replace(t, slot);
        }
        older(t);
    });
}
