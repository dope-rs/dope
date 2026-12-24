use crate::{accept, common};
use dope::queue;
use dope_manifold::{conn, io};
use dope_sys::ring;
use dope_test::play;
use std::ops;

const KIB: u32 = 1 << 10;
/// bytes that strangers may borrow; 8 KiB of them stay free, 4 KiB of the half for gifts
const POOL: u64 = 64 << 10;

/// `k` and `g` borrow KiB, paid or as a gift; `w` and `o` wait for other work, `o` even without its peer
#[derive(Default)]
pub(super) struct Peer {
    owes: bool,
    loans: Vec<conn::Loan>,
}

impl<'d> io::Protocol<'d> for Peer {
    type Host = accept::Host<'d>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 1024;
    const TX: usize = 1024;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self::default()
    }

    fn lost(&mut self, _: &mut (), _: &mut (), host: &mut Self::Host) -> ops::ControlFlow<()> {
        host.lost += 1;
        if self.owes {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.ends.push((0, cause));
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, host, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Step;
        if self.owes {
            return Ok(Step::Close.into());
        }
        let seen = wire.seen;
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let bytes = input.bytes();
        if bytes == b"?" {
            return Ok(Step::Read.into());
        }
        let bytes = input.take(bytes.len()).expect("input");
        let answer = match *bytes {
            [b'w'] => return Ok(Step::Wait.into()),
            [b'o'] => {
                self.owes = true;
                host.wake = Some(seen.wake());
                return Ok(Step::Wait.into());
            }
            [b'k', count] => {
                let size = u32::from(count) * KIB;
                self.loans
                    .push(seen.pass.purse.earn(seen.row, size, seen.now));
                b"y"
            }
            [b'g', count] => match seen.lend(u32::from(count) * KIB) {
                Some(loan) => {
                    self.loans.push(loan);
                    b"y"
                }
                None => b"n",
            },
            _ => &*bytes,
        };
        out.put(answer)?;
        Ok(Step::Rest.into())
    }
}

impl<'d> conn::Kind<'d> for Peer {
    type Protocol = Self;
    type Intake = conn::Pick<1024, 16>;
    type Pace = io::Public;
    type Door = conn::Listen<'d, common::Gauge, 1>;
    const BESIDE: bool = false;
}

pub(super) type Game<'r, 'd> = accept::Lab<'r, 'd, Peer>;
const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<256>(), ring::Depth::fixed::<512>()];

/// `count` guests in a house of `rows`, on the slots from 2 on
pub(super) fn run(rows: u32, count: u32, pool: u64, test: impl FnOnce(&mut Game<'_, '_>)) {
    use crate::accept::ports;
    ports::<Peer, 1>(rows, DEPTH, [1], pool, |t| {
        t.pass();
        for slot in 2..count + 2 {
            use crate::accept::come;
            come(t, slot);
        }
        test(t);
    });
}

fn send(t: &mut Game<'_, '_>, slot: u32, bytes: &[u8]) {
    t.net.at(slot).bytes(bytes);
    t.pass();
}

/// asks for `size` KiB; `y`: it got them
#[track_caller]
fn asks(t: &mut Game<'_, '_>, slot: u32, kind: u8, size: u8) -> Vec<u8> {
    send(t, slot, &[kind, size]);
    let answer = t.net.at(slot).got();
    t.pass();
    answer
}

pub(super) fn slow(t: &mut Game<'_, '_>, slot: u32) {
    t.net.at(slot).space(Some(0));
    send(t, slot, b"x");
    t.pass();
    assert!(t.net.at(slot).is_flying(play::What::Send));
}

/// whose connections have ended, by the order in which they came
fn gone(t: &mut Game<'_, '_>) -> Vec<u32> {
    for _ in 0..6 {
        t.pass();
    }
    t.work.host.gauge.said.gone.borrow().clone()
}

/// the longest still goes first, and no more than have to; who holds nothing stays
#[test]
fn still() {
    run(8, 8, POOL, |t| {
        for (at, slot) in (0..).zip([5, 3, 7, 4]) {
            t.time(at * 1_000);
            assert_eq!(asks(t, slot, b'k', 14), b"y");
        }
        assert!(gone(t).is_empty());
        t.time(11_500);
        assert_eq!(asks(t, 6, b'k', 1), b"y");
        assert_eq!(gone(t), [3]);
        assert_eq!(asks(t, 6, b'k', 13), b"y");
        assert!(gone(t) == [3], "as much as may be lent");
        assert_eq!(asks(t, 2, b'k', 1), b"y");
        assert_eq!(gone(t), [3, 1]);
        assert_eq!(
            dope_test::Told::said(),
            ["warn no room to lend: 0 asked for some, 1 connections end"]
        );
        t.time(71_600);
        assert_eq!(asks(t, 2, b'k', 14), b"y");
        assert_eq!(gone(t), [3, 1, 5]);
        assert_eq!(dope_test::Told::said().len(), 1, "once a minute");
    });
}

/// a gift is refused beyond half the pool, and pushes out gifts before that
#[test]
fn gift() {
    run(8, 8, POOL, |t| {
        assert_eq!(asks(t, 2, b'k', 20), b"y");
        t.time(100);
        assert_eq!(asks(t, 3, b'g', 20), b"y");
        t.time(200);
        assert_eq!(asks(t, 4, b'g', 13), b"n");
        assert_eq!(asks(t, 4, b'g', 8), b"y");
        assert!(gone(t).is_empty());
        t.time(10_150);
        assert_eq!(asks(t, 5, b'g', 1), b"y");
        assert_eq!(gone(t), [1], "the gift that has stood still for longer");
        assert_eq!(asks(t, 5, b'g', 19), b"y");
        assert_eq!(
            dope_test::Told::said(),
            ["warn no room to lend: 1 asked for some, 1 connections end"]
        );
    });
}

/// a request that is cut while it waits ends as if its peer had reset the connection
#[test]
fn cut() {
    fn way(letter: &[u8], cut: impl Fn(&mut Game<'_, '_>)) -> (usize, usize, usize) {
        let mut seen = (0, 0, 0);
        run(8, 2, POOL, |t| {
            assert_eq!(asks(t, 2, b'k', 50), b"y");
            send(t, 2, letter);
            t.time(10_100);
            cut(t);
            let old = gone(t).len();
            let host = &mut t.work.host;
            (seen.0, seen.1) = (host.lost.min(1), host.ends.len());
            assert_eq!(old, host.ends.len());
            if let Some(wake) = host.wake.take() {
                wake.wake();
            }
            seen.2 = gone(t).len();
            assert!(matches!(
                t.work.host.ends[..],
                [(_, io::Cause::Native(_) | io::Cause::Done)]
            ));
            assert_eq!(asks(t, 3, b'k', 40), b"y", "and gives back what it held");
            assert_eq!(gone(t).len(), 1);
        });
        seen
    }
    for (letter, ends) in [(b"w", 1), (b"o", 0)] {
        let peer = way(letter, |t| {
            use libc::ECONNRESET;
            t.net.at(2).fail(play::What::Pick, ECONNRESET);
        });
        assert_eq!(peer, (1, ends, 1));
        let memory = way(letter, |t| {
            assert_eq!(asks(t, 3, b'k', 7), b"y");
        });
        assert_eq!(memory, peer);
    }
}

/// a worker with a pool that is short for ever goes on for all who ask nothing of it
#[test]
fn bare() {
    run(8, 8, 0, |t| {
        for round in 0..100 {
            t.time(round * 1_000);
            for slot in 2..=9 {
                send(t, slot, b"x");
                assert_eq!(t.net.at(slot).got(), b"x");
            }
        }
        assert_eq!(asks(t, 2, b'g', 1), b"n");
        assert!(gone(t).is_empty());
        use dope::timer::Span;
        assert_ne!(t.pass(), Span::ZERO);
    });
}
