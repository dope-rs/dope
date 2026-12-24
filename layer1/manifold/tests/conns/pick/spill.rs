use crate::{common, pick};
use dope::{queue, timer, wake};
use dope_manifold::{io, worker};
use dope_sys::ring;
use dope_test::play;

pub(super) struct Mirror;

impl<'d> io::Protocol<'d> for Mirror {
    type Host = common::Host<Option<io::Cause<queue::Full>>>;
    type Work = ();
    type Hold = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 16384;
    const TX: usize = 16384;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.0 = Some(cause);
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let n = input.bytes().len().min(out.spare().max(1));
        if out.put(&input.bytes()[..n]).is_err() {
            return Ok(wire.out.tide().full().into());
        }
        input.take(n).expect("echo");
        Ok(io::Step::Rest.into())
    }
}

fn stand<'d, P, T: play::Taker, const R: u32, const W: usize>(
    t: &mut common::Game<'_, 'd, common::Pick<P, R, W>, T>,
    rows: u32,
    bytes: &[u8],
) where
    P: io::Protocol<'d, Hold = (), Host: worker::Host>,
{
    for _ in 0..rows {
        use std::net::SocketAddr;
        t.come(Some(SocketAddr::from(([10, 0, 0, 1], 1))));
    }
    if bytes.is_empty() {
        return;
    }
    for _ in 0..2 {
        for row in 0..rows {
            t.peer(row).bytes(bytes);
        }
        t.lab.calm();
    }
    for row in 0..rows {
        assert!(t.peer(row).peek(play::What::Pick).expect("receive").stays);
        t.peer(row).got();
    }
}

const ROWS: u32 = 3;
const MOVES: [Move; 12] = [
    Move::Say(0),
    Move::Say(1),
    Move::Say(2),
    Move::End,
    Move::Reset,
    Move::Full,
    Move::Free,
    Move::Read,
    Move::Pass,
    Move::Taken(Some(0)),
    Move::Taken(Some(1)),
    Move::Taken(None),
];

#[derive(Clone, Copy)]
enum Move {
    Say(u32),
    End,
    Reset,
    Full,
    Free,
    Read,
    Pass,
    /// entries a kernel thread has taken when an enter returns
    Taken(Option<u32>),
}

#[derive(Default)]
struct Peer {
    said: Vec<u8>,
    got: Vec<u8>,
    left: bool,
}

impl Peer {
    fn hear(&mut self, bytes: Vec<u8>) {
        self.got.extend(bytes);
        assert!(self.said.starts_with(&self.got), "{:?}", self.got);
    }

    fn read(&mut self, slot: play::Slot<'_>, most: usize) {
        if slot.is_flying(play::What::Send) {
            self.hear(slot.sent(most));
        }
    }

    fn say(&mut self, slot: play::Slot<'_>, bytes: &[u8]) {
        if slot.is_flying(play::What::Pick) {
            slot.bytes(bytes);
            self.said.extend(bytes);
            self.left |= bytes.is_empty();
        }
    }
}

type Game<'r, 'd, T> = common::Game<'r, 'd, common::Pick<Mirror, ROWS, 16>, T>;

fn hear<T: play::Taker>(t: &mut Game<'_, '_, T>, peers: &mut [Peer]) {
    t.lab.pass();
    for (peer, row) in peers.iter_mut().zip(0..) {
        peer.hear(t.peer(row).got());
    }
}

fn walk<T: play::Taker>(depth: [ring::Depth; 2], count: u32) {
    let moves = if T::AWAY { &MOVES[..] } else { &MOVES[..9] };
    for start in [b"".as_slice(), b"ab"] {
        for mut path in 0..moves.len().pow(count) {
            use crate::common::over;
            over::<T, common::Pick<Mirror, ROWS, 16>, _>(ROWS, depth, |t| {
                stand(t, ROWS, start);
                let mut peers: [Peer; ROWS as usize] = Default::default();
                let mut next = 0;
                for _ in 0..count {
                    let first = t.peer(0);
                    match moves[path % moves.len()] {
                        Move::Say(row) => {
                            peers[row as usize].say(t.peer(row), &[next, next + 1]);
                            next += 2;
                        }
                        Move::End => peers[0].say(first, b""),
                        Move::Reset if first.is_flying(play::What::Pick) => {
                            first.fail(play::What::Pick, libc::ECONNRESET);
                            peers[0].left = true;
                        }
                        Move::Reset => {}
                        Move::Full => first.space(Some(1)),
                        Move::Free => first.space(None),
                        Move::Read => peers[0].read(first, 1),
                        Move::Pass => hear(t, &mut peers),
                        Move::Taken(count) => t.lab.net.take(count),
                    }
                    path /= moves.len();
                }
                t.lab.net.take(None);
                t.peer(0).space(None);
                for _ in 0..24 {
                    hear(t, &mut peers);
                    for (peer, row) in peers.iter_mut().zip(0..) {
                        peer.read(t.peer(row), usize::MAX);
                    }
                }
                for (peer, row) in peers.iter_mut().zip(0..) {
                    assert!(peer.left || peer.got == peer.said, "{row}: {:?}", peer.got);
                    peer.say(t.peer(row), b"");
                }
                for _ in 0..8 {
                    hear(t, &mut peers);
                }
                assert_eq!(t.gauge.said.gone.borrow().len(), ROWS as usize);
                for _ in 0..ROWS {
                    t.open();
                }
                assert!((0..ROWS).all(|row| t.peer(row).is_flying(play::What::Pick)));
            });
        }
    }
}

const SMALL: [[ring::Depth; 2]; 3] = [
    [ring::Depth::fixed::<4>(), ring::Depth::fixed::<2>()],
    [ring::Depth::fixed::<4>(), ring::Depth::fixed::<4>()],
    [ring::Depth::fixed::<16>(), ring::Depth::fixed::<2>()],
];

#[test]
fn few() {
    for depth in SMALL {
        walk::<play::Enter>(depth, 4);
    }
}

#[test]
fn beside() {
    for depth in SMALL {
        walk::<play::Beside>(depth, 3);
    }
}

fn six(depth: [ring::Depth; 2]) {
    walk::<play::Enter>(depth, 6);
    walk::<play::Beside>(depth, 5);
}

// three programs, for what a worker lies on stays until its process ends: some 7 GB each
#[test]
#[ignore = "six moves: --release -- --exact pick::spill::first --include-ignored"]
fn first() {
    six(SMALL[0]);
}

#[test]
#[ignore = "six moves: --release -- --exact pick::spill::second --include-ignored"]
fn second() {
    six(SMALL[1]);
}

#[test]
#[ignore = "six moves: --release -- --exact pick::spill::third --include-ignored"]
fn third() {
    six(SMALL[2]);
}

const NARROW: [ring::Depth; 2] = [ring::Depth::fixed::<8>(), ring::Depth::fixed::<16>()];
const SPILT: [ring::Depth; 2] = [ring::Depth::fixed::<32>(), ring::Depth::fixed::<8>()];

fn behind(depth: [ring::Depth; 2], rounds: usize, tail: &[u8]) {
    const MOST: u32 = 8;
    common::run::<common::Pick<Mirror, MOST, 32>, _>(MOST, depth, |t| {
        stand(t, MOST, b"first");
        t.peer(0).space(Some(2));
        for _ in 0..rounds {
            for row in 0..MOST {
                t.peer(row).bytes(b"first");
            }
        }
        t.peer(0).bytes(tail);
        t.lab.enter();
        for _ in 0..rounds {
            t.lab.pass();
        }
        t.peer(0).space(None);
        let mut got = Vec::new();
        for _ in 0..2 * MOST {
            t.lab.pass();
            got.extend(t.peer(0).got());
            if t.peer(0).is_flying(play::What::Send) {
                got.extend(t.peer(0).sent(usize::MAX));
            }
        }
        let first = b"first".repeat(rounds);
        assert_eq!(got, [&first[..], tail].concat());
        if tail.is_empty() {
            assert!(t.peer(0).is_flying(play::What::Accept));
        }
        for row in 1..MOST {
            assert_eq!(t.peer(row).got(), first);
        }
    });
}

#[test]
fn unread() {
    behind(NARROW, 1, b"second");
}

#[test]
fn left() {
    behind(NARROW, 1, b"");
}

#[test]
fn spilt() {
    behind(SPILT, 1, b"second");
}

#[test]
fn gone() {
    behind(SPILT, 1, b"");
}

#[test]
fn deep() {
    behind(
        [ring::Depth::fixed::<32>(), ring::Depth::fixed::<4>()],
        2,
        b"second",
    );
}

struct Hail;

impl<'d> io::Protocol<'d> for Hail {
    type Host = ();
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = false;
    const FIRST: bool = true;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let count = input.bytes().len();
        let bytes = if count == 0 {
            b"hello..."
        } else {
            input.bytes()
        };
        out.put(bytes)?;
        input.take(count).expect("input");
        Ok(io::Step::Rest.into())
    }
}

#[test]
fn held() {
    // seventeen rows let two accepts land ahead of the receive
    common::run::<common::Pick<Hail, 17, 1>, _>(17, pick::DEPTH, |t| {
        use dope_test::Ear;
        t.open();
        assert_eq!(t.peer(0).got(), b"hello...");
        t.lab.pass();
        for row in [1, 2] {
            t.peer(row).space(Some(0));
            t.peer(row).come(None);
        }
        t.peer(0).bytes(b"held\n");
        t.lab.enter();
        use dope_manifold::worker::{Kinds as _, Run};
        let now = t.lab.now;
        let w = &mut t.lab.work;
        let mut batch = w.ring.batch().most(3);
        for _ in 0..2 {
            let greet = w.kinds.land(&mut batch, now, &mut w.host, w.bell);
            assert_eq!(greet, Run::Full);
            w.kinds.handed(&batch.hand().expect("greeting"));
        }
        assert!(batch.front().is_some());
        let run = w.kinds.land(&mut batch, now, &mut w.host, w.bell);
        assert_eq!(run, Run::Dry);
        assert!((0..3).all(|row| t.peer(row).got().is_empty()));
        assert!(Ear(t.lab.work.bell).is_rung(0));
        t.lab.pass();
        t.lab.pass();
        assert_eq!(t.peer(0).got(), b"held\n");
        for row in [1, 2] {
            assert_eq!(t.peer(row).sent(8), b"hello...");
        }
    });
}

struct Busy(usize);

impl<'d> io::Protocol<'d> for Busy {
    type Host = common::Host<Vec<u32>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 8;
    const TX: usize = 8;
    const DUPLEX: bool = false;
    const FIRST: bool = true;

    fn open(host: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        host.0.push(0);
        Self(host.0.len() - 1)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        host.0[self.0] += 1;
        wire.out.space().put(b".")?;
        Ok(io::Step::Spent.into())
    }
}

#[test]
fn fair() {
    common::run::<common::Pick<Busy, 64, 4>, _>(64, pick::DEPTH, |t| {
        t.fill(64);
        let before = t.lab.work.host.0.clone();
        assert_eq!(before.len(), 64);
        assert!(before.iter().all(|&n| n > 0));
        for _ in 0..80 {
            assert_eq!(t.lab.pass(), timer::Span::ZERO);
        }
        for (turns, start) in t.lab.work.host.0.iter().zip(before) {
            assert!((80..=81).contains(&(turns - start + 1)));
        }
    });
}

#[derive(Default)]
struct Log<'d> {
    wake: Option<wake::Wake<'d>>,
    told: Vec<u8>,
    ends: Vec<io::Cause<queue::Full>>,
}

struct Tell;

impl<'d> io::Protocol<'d> for Tell {
    type Host = common::Host<Log<'d>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        host.0.wake.get_or_insert(wire.seen.wake());
        let Some(&mut [byte]) = wire.input.take(1) else {
            return Ok(if wire.seen.ended {
                io::Step::Close.into()
            } else {
                io::Step::Rest.into()
            });
        };
        host.0.told.push(byte);
        if byte.is_ascii_uppercase() {
            wire.out.space().put(&[byte])?;
        }
        Ok(io::Step::Spent.into())
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.0.ends.push(cause);
    }
}

#[test]
fn share() {
    common::run::<common::Pick<Tell, 4, 4>, _>(4, pick::DEPTH, |t| {
        use std::mem::take;
        stand(t, 2, b"-");
        t.lab.work.host.0.told.clear();
        t.peer(0).bytes(b"ab");
        t.peer(1).bytes(b"xy");
        t.peer(0).bytes(b"Cd");
        for told in [&b"ax"[..], b"by", b"C"] {
            t.lab.work.host.0.wake.expect("first row").wake();
            assert_eq!(t.lab.pass(), timer::Span::ZERO);
            assert_eq!(take(&mut t.lab.work.host.0.told), told);
        }
        t.lab.pass();
        assert_eq!(t.peer(0).got(), b"C");
        assert_eq!(take(&mut t.lab.work.host.0.told), b"d");
        t.peer(0).bytes(b"e");
        t.peer(0).bytes(b"");
        t.lab.pass();
        assert_eq!(take(&mut t.lab.work.host.0.told), b"e");
        assert!(t.lab.work.host.0.ends.is_empty());
        t.lab.pass();
        assert_eq!(t.lab.work.host.0.ends, [io::Cause::Done]);
    });
}

#[test]
fn lost() {
    common::run::<common::Pick<Tell, 4, 4>, _>(4, pick::DEPTH, |t| {
        t.open();
        t.peer(0).space(Some(0));
        t.peer(0).bytes(b"A");
        t.lab.pass();
        t.lab.pass();
        assert!(t.peer(0).is_flying(play::What::Send));
        t.peer(0).bytes(b"b");
        t.peer(0).fail(play::What::Send, libc::ECONNRESET);
        t.lab.pass();
        assert_eq!(t.lab.work.host.0.told, b"Ab");
        assert!(matches!(t.lab.work.host.0.ends[..], [io::Cause::Native(_)]));
    });
}
