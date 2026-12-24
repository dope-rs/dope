use crate::common;
use dope::{queue, timer, wake};
use dope_manifold::{chore, io, worker};
use dope_sys::ring;
use dope_test::{alloc, play};
use std::{cell, marker, ops};

mod after;
mod away;
mod crowd;
mod cut;
mod fair;
mod house;
mod late;
mod left;
mod pool;
pub(super) mod real;
mod road;
mod share;
mod spill;

const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<4096>(); 2];

// stop counting before the played kernel copies the reply
struct Count<'a, H>(
    &'a cell::Cell<Option<alloc::Span>>,
    &'a cell::Cell<Option<alloc::Activity>>,
    marker::PhantomData<H>,
);

impl<'d, H> chore::Chore<'d> for Count<'_, H> {
    type Host = H;
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        _: &mut H,
        _: timer::Tick,
        _: wake::Wake<'d>,
    ) -> ops::ControlFlow<(), timer::Due> {
        self.1.set(Some(self.0.take().expect("span").finish()));
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}

pub(super) fn count<'d, T: worker::Kinds<'d, worker::Zero, Host: worker::Host>>(
    lab: &mut play::Lab<'_, 'd, T>,
) -> alloc::Activity {
    lab.enter();
    use dope_manifold::chore::Chores;
    let (span, made) = Default::default();
    let count = Count(&span, &made, marker::PhantomData);
    let mut front = Chores::new(count, &mut lab.work.host);
    span.set(Some(alloc::Span::begin()));
    lab.step(&mut front);
    made.take().expect("activity")
}

struct Echo;

impl<'d> io::Protocol<'d> for Echo {
    type Host = ();
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut (), _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let (input, mut out) = (&mut wire.input, wire.out.space());
        assert_eq!(input.take(2).expect("head"), &[5, 0]);
        out.put(&[5])?;
        out.put(input.take(5).expect("body"))?;
        Ok(io::Step::Rest.into())
    }
}

#[test]
fn echo() {
    common::run::<common::Pick<Echo, 1000, 4>, _>(1000, DEPTH, |t| {
        t.fill(1000);
        let mark = t.lab.net.log().len();
        for turn in 1..=3 {
            t.peer(0).bytes(b"\x05\0hello");
            assert_ne!(t.lab.pass(), timer::Span::ZERO);
            assert_eq!(t.peer(0).got(), b"\x05hello");
            assert_eq!(
                t.lab.net.log()[mark..],
                [play::What::Now, play::What::Pick].repeat(turn)
            );
        }
    });
}

#[test]
fn same() {
    use crate::common::Game;
    fn one<const R: u32>(t: &mut Game<'_, '_, common::Pick<Echo, R, 4>>) {
        let mark = t.lab.net.log().len();
        t.peer(R - 1).bytes(b"\x05\0hello");
        for _ in 0..2 {
            let made = count(&mut t.lab);
            assert_eq!((made.allocs, made.bytes), (0, 0));
        }
        assert_eq!(t.peer(R - 1).got(), b"\x05hello");
        assert_eq!(t.lab.net.log()[mark..], [play::What::Now, play::What::Pick]);
    }
    common::run::<common::Pick<Echo, 1, 4>, _>(1, DEPTH, |t| {
        t.open();
        one(t);
    });
    common::run::<common::Pick<Echo, 1001, 4>, _>(1001, DEPTH, |t| {
        t.fill(1001);
        for row in 0..1000 {
            t.peer(row).space(Some(0));
            t.peer(row).bytes(b"\x05\0hello");
            if row % 4 == 3 {
                t.lab.pass();
                t.lab.pass();
            }
        }
        t.lab.calm();
        assert!((0..1000).all(|row| t.peer(row).is_flying(play::What::Send)));
        one(t);
        for row in 0..1000 {
            t.peer(row).space(None);
            assert_eq!(t.peer(row).sent(6), b"\x05hello");
        }
        t.lab.pass();
    });
}

#[derive(Default)]
struct Log<'d> {
    turns: usize,
    wakes: Vec<wake::Wake<'d>>,
    order: Vec<u32>,
    ends: Vec<io::Cause<queue::Full>>,
}

struct Line;

impl<'d> io::Protocol<'d> for Line {
    type Host = common::Host<Log<'d>>;
    type Hold = ();
    type Work = Option<u32>;
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 512;
    const TX: usize = 80;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            work,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        host.0.turns += 1;
        let (input, mut out) = (&mut wire.input, wire.out.space());
        let work = work.keep();
        if let Some(id) = work.take() {
            host.0.order.push(id);
            out.put(&id.to_le_bytes())?;
            return Ok(io::Step::Rest.into());
        }
        let Some(end) = input.bytes().iter().position(|&b| b == b'\n') else {
            return Ok(io::Step::Rest.into());
        };
        if let [b'?', a, b, b'\n'] = &input.bytes()[..=end] {
            *work = Some(u32::from(*a) * 100 + u32::from(*b));
            input.take(4).expect("question");
            host.0.wakes.push(wire.seen.wake());
            return Ok(io::Step::Wait.into());
        }
        let size = out.spare().min(end + 1);
        if size == 0 {
            return Ok(wire.out.tide().full().into());
        }
        out.put(input.take(size).expect("line"))?;
        Ok(io::Step::Rest.into())
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.0.ends.push(cause);
    }
}

#[test]
fn parts() {
    common::run::<common::Pick<Line, 2, 1>, _>(2, DEPTH, |t| {
        t.fill(2);
        let mut line = [b'p'; 202];
        line[201] = b'\n';
        for (part, room) in [
            (&line[..80], 432),
            (&line[80..158], 354),
            (&line[158..], 390),
        ] {
            t.peer(0).bytes(part);
            t.lab.pass();
            t.lab.pass();
            assert_eq!([t.peer(0).room(), t.peer(1).room()], [room, 512]);
        }
        assert_eq!(t.peer(0).got(), &line[..160]);
        t.lab.pass();
        assert_eq!(t.peer(0).got(), &line[160..]);
        t.lab.calm();
        t.peer(1).bytes(b"?A \n");
        assert_eq!(count(&mut t.lab).allocs, 1, "only the first wake");
    });
}

#[test]
fn waits() {
    common::run::<common::Pick<Line, 1000, 4>, _>(1000, DEPTH, |t| {
        t.fill(1000);
        for row in 0..1000 {
            t.peer(row).bytes(&[
                b'?',
                b'A' + (row / 100) as u8,
                32 + (row % 100) as u8,
                b'\n',
            ]);
            if row % 4 == 3 {
                t.lab.pass();
            }
        }
        t.lab.calm();
        assert_eq!(t.lab.work.host.0.turns, 1000);
        assert_eq!(t.lab.net.count(), 1001);
        assert!((0..1000).all(|row| t.peer(row).is_flying(play::What::Pick)));
        for wake in &t.lab.work.host.0.wakes {
            wake.wake();
        }
        t.lab.pass();
        assert_eq!(t.lab.work.host.0.turns, 2000);
        assert_eq!(t.lab.work.host.0.order.len(), 1000);
        for row in 0..1000 {
            let id = row + 6532;
            assert_eq!(t.lab.work.host.0.order[row as usize], id);
            assert_eq!(t.peer(row).got(), id.to_le_bytes());
        }
        assert!(t.lab.work.bell.is_empty());
        t.lab.work.host.0.wakes.clear();
        for row in 0..1000 {
            t.peer(row).bytes(b"?A \n");
            if row % 4 == 3 {
                assert_eq!(count(&mut t.lab).allocs, 0);
            }
        }
        assert_eq!(t.lab.work.host.0.wakes.len(), 1000);
    });
}

#[test]
fn front() {
    common::run::<common::Pick<Line, 64, 64>, _>(64, DEPTH, |t| {
        t.fill(64);
        for cut in 1..=200 {
            let mut line = [0; 201];
            for row in 0..64 {
                line.fill(row as u8 + 33);
                t.peer(row).bytes(&line[..cut]);
            }
            t.lab.calm();
            for row in (0..64).rev() {
                assert_eq!(t.peer(row).room(), 512 - cut);
                line.fill(row as u8 + 33);
                line[200] = b'\n';
                t.peer(row).bytes(&line[cut..]);
            }
            for n in [80, 80, 41] {
                t.lab.pass();
                for row in 0..64 {
                    line.fill(row as u8 + 33);
                    if n == 41 {
                        line[40] = b'\n';
                    }
                    assert_eq!(t.peer(row).got(), &line[..n], "cut {cut}, row {row}");
                }
            }
            t.lab.calm();
        }
    });
}

#[test]
fn dry() {
    common::run::<common::Pick<Line, 20, 4>, _>(20, DEPTH, |t| {
        t.fill(20);
        for turn in 0..5 {
            let four = turn * 4..turn * 4 + 4;
            for row in if turn == 0 { 0..20 } else { four.clone() } {
                assert!(t.peer(row).is_flying(play::What::Pick));
                t.peer(row).bytes(&[row as u8 + b'B', b'\n']);
            }
            t.lab.time(u64::from(turn + 1));
            assert_eq!(
                t.lab.pass(),
                timer::Span::ZERO,
                "somebody stands in the line"
            );
            for row in four {
                assert_eq!(t.peer(row).got(), [row as u8 + b'B', b'\n']);
            }
        }
        t.lab.calm();
        assert_eq!((t.lab.work.host.0.turns, t.lab.net.count()), (20, 21));
        assert!((0..20).all(|row| t.peer(row).is_flying(play::What::Pick)));
        t.lab.time(60_005);
        t.lab.calm();
        assert!(t.peer(19).is_flying(play::What::Pick));
        t.lab.time(60_006);
        t.lab.calm();
        assert!(t.gauge.said.gone.borrow().contains(&19));
    });
}

#[test]
fn slow() {
    common::run::<common::Pick<Line, 1, 4>, _>(1, DEPTH, |t| {
        t.open();
        let line = b"some answer\n";
        for part in [&line[..4], &line[4..]] {
            t.peer(0).bytes(part);
            t.lab.calm();
        }
        assert_eq!(t.peer(0).got(), line);
        let mut extra = None;
        for n in 0..=line.len() {
            t.peer(0).space(Some(n));
            t.peer(0).bytes(line);
            t.lab.pass();
            let made = count(&mut t.lab);
            if n == line.len() {
                assert_eq!((made.allocs, made.bytes), (0, 0));
            } else if n == 0 {
                // the first road of a worker as well
                assert!(made.allocs <= 1 + 3);
            } else {
                assert_eq!(
                    made.allocs, 1,
                    "only the bytes: their place was here before"
                );
                let rest = line.len() - n;
                assert_eq!(made.bytes, rest + *extra.get_or_insert(made.bytes - rest));
            }
            let mut read = t.peer(0).got();
            assert_eq!(read, &line[..n]);
            t.peer(0).space(None);
            t.peer(0).bytes(b"next\n");
            t.lab.pass();
            while t.peer(0).is_flying(play::What::Send) {
                read.extend(t.peer(0).sent(2));
                t.lab.pass();
            }
            read.extend(t.peer(0).got());
            assert_eq!(read, b"some answer\nnext\n");
            t.lab.calm();
        }
        t.peer(0).bytes(b"?A \n");
        t.lab.calm();
        let turns = t.lab.work.host.0.turns;
        t.peer(0).bytes(b"later\n");
        t.lab.calm();
        assert_eq!(t.lab.work.host.0.turns, turns);
        t.peer(0).bytes(b"");
        t.lab.pass();
        assert_eq!(t.lab.work.host.0.turns, turns);
        t.lab.work.host.0.wakes[0].wake();
        t.lab.pass();
        assert_eq!(
            t.peer(0).got(),
            [&6532u32.to_le_bytes()[..], b"later\n"].concat()
        );
        t.lab.pass();
        assert_eq!(t.lab.work.host.0.ends, [io::Cause::Peer]);
    });
}

#[test]
fn flood() {
    // with too little to lend it stops when its page is full, else it reads on beside the answer
    for (pool, is_on) in [(1024, false), (1 << 40, true)] {
        use crate::common::within;
        use dope_test::play::Enter;
        within::<Enter, common::Pick<Line, 1, 4>, _>((1, pool), DEPTH, |t| {
            t.open();
            t.peer(0).space(Some(0));
            let mut line = [b'f'; 80];
            line[79] = b'\n';
            t.peer(0).bytes(&line);
            t.lab.calm();
            for n in [80, 80, 80, 80, 80, 80, 32] {
                t.peer(0).bytes(&line[..n]);
                t.lab.calm();
            }
            assert_eq!(t.peer(0).is_flying(play::What::Pick), is_on);
            t.peer(0).space(None);
            assert_eq!(t.peer(0).sent(80), line);
            for _ in 0..6 {
                t.lab.pass();
                assert_eq!(t.peer(0).got(), line);
            }
            t.lab.calm();
            t.peer(0).bytes(&line[32..]);
            t.lab.pass();
            assert_eq!(t.peer(0).got(), line);
        });
    }
}

#[test]
fn late() {
    common::run::<common::Pick<Line, 2, 1>, _>(2, DEPTH, |t| {
        t.fill(2);
        t.lab.net.watch();
        for (row, size, ask) in [(0, 511, "pick 2:81 first,"), (1, 512, "pick 3:80,")] {
            let mut line = [b'x'; 512];
            line[size - 1] = b'\n';
            t.peer(row).bytes(&line[..size]);
            t.lab.pass();
            assert!(t.lab.net.trace().iter().any(|s| s.contains(ask)));
            t.lab.calm();
        }
    });
}

#[test]
fn reset() {
    common::run::<common::Pick<Line, 2, 4>, _>(2, DEPTH, |t| {
        t.fill(2);
        t.peer(0).space(Some(0));
        t.peer(0).bytes(b"slow\n");
        t.peer(1).bytes(b"fast\n");
        t.lab.pass();
        t.lab.pass();
        assert_eq!(t.peer(1).got(), b"fast\n");
        t.peer(1).bytes(b"");
        t.lab.time(6_000);
        assert_eq!(t.peer(0).sent(1), b"s");
        assert_eq!(t.lab.pass(), timer::Span::ms(4000));
        assert!(t.asked().ends_with(&[play::What::Close, play::What::Send]));
        assert!(t.peer(1).is_flying(play::What::Accept));
        t.lab.time(10_000);
        t.lab.pass();
        assert!(t.asked().ends_with(&[play::What::Reset, play::What::End]));
        t.lab.pass();
        assert!(t.asked().ends_with(&[play::What::End, play::What::Close]));
        assert_eq!(*t.gauge.said.gone.borrow(), [1, 0]);
        assert_eq!(t.lab.work.host.0.ends, [io::Cause::Peer, io::Cause::Late]);
        assert_eq!(t.open(), 1);
        assert!(t.peer(0).is_flying(play::What::Accept));
    });
}

#[test]
fn goodbye() {
    let depth = [ring::Depth::fixed::<8>(), ring::Depth::fixed::<16>()];
    for n in [0, 1, 3] {
        use crate::accept::{PLENTY, Peer, ports};
        ports::<common::Pick<Peer, 1, 1>, 1>(1, depth, [1], PLENTY, |t| {
            t.pass();
            use crate::accept::come;
            come(t, 2);
            t.net.at(2).bytes(b"b");
            t.pass();
            t.time(11_000);
            t.net.at(2).space(Some(n));
            t.net.at(1).done(play::What::Poll);
            t.pass();
            assert_eq!(t.net.at(2).got(), &b"bye"[..n]);
            t.pass();
            assert_eq!(t.work.host.ends, [(0, io::Cause::Spare)]);
            t.pass();
            assert!(t.net.at(2).is_flying(play::What::Accept));
            assert!(
                !t.net
                    .log()
                    .iter()
                    .any(|op| matches!(op, play::What::Send | play::What::Shut))
            );
        });
    }
}
