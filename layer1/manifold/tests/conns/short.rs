use crate::{accept, common};
use dope::queue;
use dope_manifold::{conn, io};
use dope_sys::ring;
use dope_test::play;
use std::ops;

const SHARE: u32 = 1 << 26;
const RX: u64 = 131_072;
const UNIT: u64 = 2 * SHARE as u64;
const PLENTY: u64 = RX * UNIT;
/// an accept: the estimate for a connection and its first window
const COME: u64 = RX + ASK;
/// a receive: its budget and one window more
const ASK: u64 = 2 * 1024;

/// `w` and `o` wait for other work, and `o` finishes it without its peer
#[derive(Default)]
pub(super) struct Peer {
    owes: bool,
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
        let wake = wire.seen.wake();
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let bytes = input.bytes();
        if bytes == b"?" {
            return Ok(Step::Read.into());
        }
        let bytes = input.take(bytes.len()).expect("input");
        match &*bytes {
            b"w" => return Ok(Step::Wait.into()),
            b"o" => {
                self.owes = true;
                host.wake = Some(wake);
                return Ok(Step::Wait.into());
            }
            // taken, and more must follow
            [b'k', ..] => return Ok(Step::Read.into()),
            _ => {}
        }
        out.put(bytes)?;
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

pub(super) fn run(rows: u32, count: u32, test: impl FnOnce(&mut Game<'_, '_>)) {
    accept::ports::<Peer, 1>(rows, DEPTH, [1], SHARE, |t| {
        t.work.host.gauge.said.left.set(Some(PLENTY));
        t.pass();
        for slot in 2..count + 2 {
            accept::come(t, slot);
        }
        test(t);
    });
}

fn low(t: &mut Game<'_, '_>) {
    let gauge = &t.work.host.gauge;
    gauge.said.left.set(Some(7));
    gauge.said.shut.set(true);
    accept::come(t, gauge.said.come.get() + 2);
}

fn send(t: &mut Game<'_, '_>, slot: u32, bytes: &[u8]) {
    t.net.at(slot).bytes(bytes);
    t.pass();
}

pub(super) fn slow(t: &mut Game<'_, '_>, slot: u32) {
    t.net.at(slot).space(Some(0));
    send(t, slot, b"x");
    t.pass();
    assert!(t.net.at(slot).is_flying(play::What::Send));
}

fn drain(t: &mut Game<'_, '_>, count: usize) {
    for _ in 0..20 {
        if t.net
            .log()
            .iter()
            .filter(|&&op| op == play::What::Reset)
            .count()
            == count
        {
            return;
        }
        t.pass();
    }
    panic!("missing reset batch of {count}");
}

fn recover(t: &mut Game<'_, '_>) {
    t.work.host.gauge.said.left.set(Some(PLENTY));
    t.work.host.gauge.said.shut.set(false);
    t.pass();
    t.pass();
}

#[test]
fn short() {
    run(61, 60, |t| {
        for slot in 42..=61 {
            send(t, slot, b"w");
        }
        for slot in (22..=41).rev() {
            t.time(u64::from(42 - slot));
            if slot % 2 == 1 {
                slow(t, slot);
            } else {
                send(t, slot, b"?");
            }
        }
        low(t);
        drain(t, 20);
        let gauge = t.work.host.gauge.clone();
        assert_eq!(
            *gauge.said.gone.borrow(),
            (20..40).rev().collect::<Vec<_>>()
        );
        drain(t, 40);
        assert_eq!(gauge.said.gone.borrow()[20..], (0..20).collect::<Vec<_>>());
        recover(t);
        assert_eq!(gauge.said.gone.borrow().len(), 40);
        assert!(gauge.said.reads.borrow().ends_with(&[0, 0, 20, 20, 40]));
        assert_eq!(
            dope_test::Told::said(),
            [
                "warn memory is short, 7 bytes left",
                "info enough memory again",
            ]
        );
    });
}

#[test]
fn batch() {
    run(66, 65, |t| {
        for slot in (2..=66).rev() {
            t.time(u64::from(67 - slot));
            slow(t, slot);
        }
        low(t);
        drain(t, 64);
        recover(t);
        let gauge = &t.work.host.gauge;
        assert_eq!(*gauge.said.gone.borrow(), (1..65).rev().collect::<Vec<_>>());
        assert!(gauge.said.reads.borrow().ends_with(&[0, 64]));
    });
}

#[test]
fn level() {
    run(11, 10, |t| {
        for slot in [10, 5, 8, 3] {
            t.net.at(slot).bytes(b"?");
        }
        t.pass();
        low(t);
        drain(t, 4);
        assert_eq!(*t.work.host.gauge.said.gone.borrow(), [1, 3, 6, 8]);
    });
}

#[test]
fn scale() {
    accept::ports::<Peer, 1>(1, DEPTH, [1], SHARE, |t| {
        let gauge = t.work.host.gauge.clone();
        gauge
            .said
            .left
            .set(Some((512 * COME + 10_000 * ASK) * UNIT));
        t.pass();
        accept::come(t, 2);
        for n in 1..=10_000 {
            t.time(n * 1000);
            send(t, 2, &[1; 1024]);
            assert_eq!(t.net.at(2).got(), [1; 1024]);
            t.pass();
        }
        assert_eq!(*gauge.said.reads.borrow(), [0]);
        // the next read falls on the first partial send after 488 more accepts and two more windows
        gauge
            .said
            .left
            .set(Some((488 * COME + 2 * ASK + 1024) * UNIT));
        for i in 1..=1000 {
            send(t, 2, b"");
            accept::come(t, 2);
            assert_eq!(gauge.said.reads.borrow().len(), 1 + i / 512);
        }
        // 512 sent late, and what the kernel buffers once the receive stops
        gauge.said.left.set(Some((512 + RX) * UNIT));
        t.net.at(2).space(Some(512));
        send(t, 2, &[1; 1024]);
        assert_eq!(t.net.at(2).got(), [1; 512]);
        t.pass();
        assert_eq!(*gauge.said.reads.borrow(), [0, 512, 1000]);
        assert_eq!(t.net.at(2).sent(512), [1; 512]);
        t.pass();
        send(t, 2, b"w");
        t.pass();
        assert_eq!(gauge.said.reads.borrow().len(), 3);
        send(t, 2, &[1; 1024]);
        assert_eq!(*gauge.said.reads.borrow(), [0, 512, 1000, 1000]);
    });
}

#[test]
fn ceiling() {
    accept::ports::<Peer, 1>(1, DEPTH, [1], SHARE, |t| {
        let gauge = t.work.host.gauge.clone();
        // one byte past two windows and the short send, then one past another window and the held input
        gauge.said.left.set(Some((2 * ASK + 1024 + 1) * UNIT));
        t.pass();
        accept::come(t, 2);
        t.net.at(2).space(Some(512));
        send(t, 2, &[1; 1024]);
        t.pass();
        assert_eq!(*gauge.said.reads.borrow(), [0]);
        gauge.said.left.set(Some((511 + ASK + RX + 1) * UNIT));
        assert_eq!(t.net.at(2).sent(1), [1]);
        t.pass();
        assert_eq!(*gauge.said.reads.borrow(), [0, 0]);
        assert_eq!(t.net.at(2).sent(511), [1; 511]);
        t.pass();
        send(t, 2, b"w");
        t.pass();
        send(t, 2, &[1; 1024]);
        assert_eq!(*gauge.said.reads.borrow(), [0, 0]);
    });
}

#[test]
fn none() {
    accept::ports::<Peer, 1>(3, DEPTH, [1], SHARE, |t| {
        t.pass();
        for slot in 2..=4 {
            accept::come(t, slot);
        }
        slow(t, 2);
        send(t, 3, b"?");
        t.time(9000);
        t.pass();
        assert!(t.work.host.gauge.said.gone.borrow().is_empty());
        assert_eq!(*t.work.host.gauge.said.reads.borrow(), [0]);
        assert!(dope_test::Told::said().is_empty());
    });
}

/// with nobody left to cut new connections are still let in and served
#[test]
fn open() {
    run(2, 1, |t| {
        send(t, 2, b"w");
        low(t);
        let gauge = t.work.host.gauge.clone();
        for _ in 0..4 {
            t.pass();
        }
        assert_eq!(*gauge.said.gone.borrow(), [0]);
        let reads = gauge.said.reads.borrow().len();
        for ms in 0..300 {
            t.time(ms);
            t.pass();
            let looks = gauge.said.reads.borrow().len() - reads;
            assert!(looks <= 1 + ms as usize / 100, "{looks} looks in {ms} ms");
            assert!(t.net.at(2).is_flying(play::What::Accept));
        }
        gauge.said.shut.set(false);
        accept::come(t, 2);
        send(t, 2, b"x");
        assert_eq!(t.net.at(2).got(), b"x");
    });
}

/// requests that wait for other work are cut last, the nearest due first
#[test]
fn last() {
    run(6, 5, |t| {
        for slot in [3, 2] {
            t.time(u64::from(10 - slot));
            send(t, slot, b"w");
        }
        send(t, 4, b"?");
        slow(t, 5);
        low(t);
        for _ in 0..20 {
            t.pass();
        }
        let gone = t.work.host.gauge.said.gone.borrow().clone();
        // the slow send and the open request, then the idle one, then those that wait
        assert_eq!((gone.len(), &gone[2..]), (5, &[4, 1, 0][..]));
    });
}

/// a request that is cut while it waits ends as if its peer had reset the connection
#[test]
fn cut() {
    fn way(letter: &[u8], cut: impl Fn(&mut Game<'_, '_>)) -> (usize, usize, usize) {
        let mut seen = (0, 0, 0);
        run(2, 1, |t| {
            send(t, 2, letter);
            cut(t);
            for _ in 0..4 {
                t.pass();
            }
            let host = &mut t.work.host;
            (seen.0, seen.1) = (host.lost.min(1), host.ends.len());
            if let Some(wake) = host.wake.take() {
                wake.wake();
            }
            for _ in 0..4 {
                t.pass();
            }
            let host = &t.work.host;
            assert!(matches!(
                host.ends[..],
                [(_, io::Cause::Native(_) | io::Cause::Done)]
            ));
            seen.2 = host.gauge.said.gone.borrow().len();
        });
        seen
    }
    for (letter, ends) in [(b"w", 1), (b"o", 0)] {
        let peer = way(letter, |t| {
            use libc::ECONNRESET;
            t.net.at(2).fail(play::What::Pick, ECONNRESET);
        });
        assert_eq!(peer, (1, ends, 1));
        let memory = way(letter, low);
        assert_eq!(memory, peer);
    }
}

/// received bytes count, wherever they are kept
#[test]
fn says() {
    run(9, 8, |t| {
        let gauge = t.work.host.gauge.clone();
        gauge.said.left.set(Some(7));
        for slot in 2..=9 {
            t.time(u64::from(slot));
            for _ in 0..RX / ASK / 8 {
                if t.net.at(slot).is_flying(play::What::Pick) {
                    send(t, slot, &[b'k'; 1024]);
                }
            }
        }
        for _ in 0..20 {
            t.pass();
        }
        assert_eq!(gauge.said.gone.borrow().len(), 8, "the memory was not read");
        let said = dope_test::Told::said();
        assert_eq!(said, ["warn memory is short, 7 bytes left"]);
    });
}
