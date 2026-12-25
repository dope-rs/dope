use crate::common;
use dope::{queue, timer, wake};
use dope_manifold::{io, keep, worker};
use dope_sys::ring;
use dope_test::play;

pub(super) const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<4>(), ring::Depth::fixed::<8>()];
pub(super) const LOAD: &[u8] = &[7; 100_000];

#[derive(Default)]
pub(super) struct Host<'d> {
    pub(super) turns: usize,
    pub(super) ends: Vec<io::Cause<queue::Full>>,
    wakes: Vec<wake::Wake<'d>>,
    rung: Vec<u32>,
    push: Vec<u8>,
    seen: Vec<u8>,
}

impl worker::Host for Host<'_> {
    type Log = dope_test::Told;
}

pub(super) struct Made;

impl Default for Made {
    fn default() -> Self {
        use dope_manifold::log::Log;
        dope_test::Told::info(format_args!("made"));
        Self
    }
}

pub(super) struct Key<const BOTH: bool>;

impl<'d, const BOTH: bool> io::Protocol<'d> for Key<BOTH> {
    type Host = Host<'d>;
    type Hold = ();
    type Work = (keep::Plain<Made>, keep::Table<(), 3>);
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = BOTH;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            io: wire,
            host,
            work,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        host.turns += 1;
        let (input, mut out) = (&mut wire.input, wire.out.space());
        if input.bytes().first() == Some(&b'?') {
            return Ok(io::Step::Read.into());
        }
        let Some(byte) = host.push.pop().or_else(|| input.take(1).map(|b| b[0])) else {
            use dope_manifold::keep::Work;
            if let Work::Kept((_, table)) = work
                && table.waits() != 0
            {
                while let Some(member) = table.ready() {
                    host.rung.push(member.row());
                }
                wire.seen.wake().wake();
                return Ok(io::Step::Wait.into());
            }
            return Ok(io::Step::Rest.into());
        };
        host.seen.push(byte);
        match byte {
            b'f' => {
                if out.put(&[1; 17]).is_ok() {
                    panic!("oversized output accepted")
                };
                let step = wire.out.tide().full();
                assert_eq!(step, io::Step::Stuck);
                Ok(step.into())
            }
            b'n' => Ok(io::Step::Rest.into()),
            b'r' => Ok(io::Step::Read.into()),
            b't' => {
                let due = wire.seen.now.after(timer::Span::ms(20));
                Ok(io::Step::Rest.by(due))
            }
            b'i' => {
                host.wakes.push(wire.seen.wake());
                Ok(io::Step::Rest.into())
            }
            b'w' => {
                host.wakes.push(wire.seen.wake());
                let table = &mut work.keep().1;
                for _ in 0..3 {
                    use dope::timer::Due;
                    let member = table.open(host, Due::NONE).expect("work");
                    host.wakes.push(member.wake(wire.seen.wake()));
                }
                Ok(io::Step::Wait.into())
            }
            _ => {
                out.put(b"SECRET")?;
                match byte {
                    b'x' => Err(queue::Full),
                    b'c' => Ok(io::Step::Close.into()),
                    b'b' => {
                        if out.put(&[0; 11]).is_ok() {
                            panic!("output accepted past the tail")
                        };
                        let step = wire.out.tide().full();
                        assert_eq!(step, io::Step::Room);
                        Ok(step.into())
                    }
                    _ => Ok(io::Step::Rest.into()),
                }
            }
        }
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<queue::Full>) {
        host.ends.push(cause);
    }
}

#[test]
fn never() {
    common::run::<common::Own<Key<false>, true>, _>(1, DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"f");
        t.lab.pass();
        assert_eq!(t.lab.work.host.turns, 1);
        assert_eq!(t.lab.work.host.ends, [io::Cause::Full]);
        assert_eq!(t.open(), 0);
        t.peer(0).bytes(&[b'?'; 16]);
        t.lab.pass();
        assert_eq!(t.lab.work.host.ends, [io::Cause::Full; 2]);
        assert!(t.peer(0).is_flying(play::What::Accept));
        assert_eq!(t.lab.net.count(), 2);
    });
}

#[test]
fn both() {
    common::run::<common::Own<Key<true>, true>, _>(1, DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"b");
        t.lab.pass();
        assert!(t.peer(0).is_flying(play::What::Send) && t.peer(0).is_flying(play::What::Recv));
        t.peer(0).bytes(b"bn");
        t.lab.pass();
        assert_eq!(t.lab.work.host.seen, b"bb");
        for _ in 0..2 {
            assert!(
                t.peer(0).is_flying(play::What::Recv),
                "beside an unread word"
            );
            assert_eq!(t.peer(0).sent(6), b"SECRET");
            t.lab.pass();
        }
        assert_eq!(t.lab.work.host.seen, b"bbn");
        assert_eq!(t.peer(0).room(), 14, "asked for behind two letters");
        for byte in *b"bn" {
            t.peer(0).bytes(&[byte]);
            t.lab.pass();
        }
        assert_eq!(t.lab.work.host.seen, b"bbnbn");
        assert_eq!(t.peer(0).sent(6), b"SECRET");
        t.lab.pass();
        assert_eq!(t.lab.work.host.turns, 5);
    });
}

/// reads words of four letters; answers the first with more than fits
struct Long(usize);

impl<'d> io::Protocol<'d> for Long {
    type Host = common::Host<Vec<u8>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(0)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, host, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        while let Some(word) = wire.input.take(4) {
            if host.0.is_empty() {
                self.0 = 40;
            }
            host.0.extend_from_slice(word);
        }
        while self.0 != 0 {
            let count = wire.out.space().pour(&[b'l'; 40][..self.0]);
            if count == 0 {
                return Ok(wire.out.tide().full().into());
            }
            self.0 -= count;
        }
        Ok(io::Step::Read.into())
    }
}

/// reads one word per turn, and has more output than fits
struct Slow(usize);

impl<'d> io::Protocol<'d> for Slow {
    type Host = common::Host<Vec<u8>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(40)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, host, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        if let Some(word) = wire.input.take(4) {
            host.0.extend_from_slice(word);
        }
        let mut step = io::Step::Read;
        while self.0 != 0 && step == io::Step::Read {
            let count = wire.out.space().pour(&[b's'; 40][..self.0]);
            self.0 -= count;
            if count == 0 {
                step = wire.out.tide().full();
            }
        }
        while !wire.input.is_empty() {
            if wire.units.spend().is_err() {
                return Ok(io::Step::Spent.into());
            }
        }
        Ok(step.into())
    }
}

/// a full input and a peer that reads nothing: a spent turn continues in the next pass
#[test]
fn spends() {
    common::run::<common::Own<Slow, true>, _>(1, DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"one two six ten ");
        for count in 1..=4 {
            t.lab.pass();
            assert_eq!(t.lab.work.host.0.len(), 4 * count, "nobody goes on");
        }
        assert_eq!(t.peer(0).sent(16), [b's'; 16]);
        t.lab.pass();
        assert!(t.peer(0).is_flying(play::What::Recv));
    });
}

/// half a word, and a peer that reads nothing: a blocked output does not stop the receive
#[test]
fn hears() {
    common::run::<common::Own<Long, true>, _>(1, DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"longab");
        t.lab.pass();
        assert!(t.peer(0).is_flying(play::What::Send));
        assert!(t.peer(0).is_flying(play::What::Recv), "nobody listens");
        t.peer(0).bytes(b"cd");
        t.lab.pass();
        assert_eq!(t.lab.work.host.0, b"longabcd");
        let mut heard = Vec::new();
        while t.peer(0).is_flying(play::What::Send) {
            heard.extend(t.peer(0).sent(16));
            t.lab.pass();
        }
        assert_eq!(heard, [b'l'; 40]);
    });
}

#[test]
fn behind() {
    common::run::<common::Own<Key<false>, true>, _>(1, DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"i");
        t.lab.pass();
        for i in 1..=2 {
            t.lab.work.host.push = vec![b'a'];
            t.lab.work.host.wakes[0].wake();
            t.lab.pass();
            assert_eq!(t.lab.work.host.turns, 1 + i);
        }
        t.peer(0).bytes(b"n");
        t.lab.pass();
        assert_eq!(t.lab.work.host.turns, 3);
        assert_eq!(t.peer(0).sent(3), b"SEC");
        t.lab.pass();
        assert_eq!(t.peer(0).sent(99), b"RETSECRET");
        t.lab.pass();
        assert_eq!(t.lab.work.host.seen, b"iaan");
        assert_eq!(t.peer(0).room(), 16);
    });
}

#[test]
fn bells() {
    use dope_manifold::worker::Kinds;
    common::run::<common::Own<Key<false>, true>, _>(2, DEPTH, |t| {
        use dope::wake::Size;
        use dope_test::Ear;
        t.fill(2);
        t.peer(1).bytes(b"w");
        t.lab.pass();
        let [own, a, b, c] = t.lab.work.host.wakes[..] else {
            panic!("row and three members")
        };
        let other = own.at.after(Size::of(1, 3)).rows(0);
        let others = [other.at(0), other.at(1)];
        let bell = t.lab.work.bell;
        for at in others {
            bell.wake(at).wake();
        }
        let now = t.lab.now;
        let work = &mut t.lab.work;
        assert!(!work.kinds.rest(now, &mut work.host).is_past(now));
        for wake in [c, b, own, a] {
            wake.wake();
        }
        assert!(Ear(bell).is_rung(own.at));
        t.lab.pass();
        assert_eq!(t.lab.work.host.turns, 2);
        assert_eq!(t.lab.work.host.rung, [0, 1, 2]);
        assert!(Ear(bell).is_rung(own.at));
        t.lab.pass();
        assert_eq!(t.lab.work.host.turns, 3);
        assert!(others.into_iter().all(|at| Ear(bell).is_rung(at)));
        assert!(!Ear(bell).is_rung(own.at));
    });
}

#[test]
fn full() {
    use dope_manifold::worker::Kinds;
    let depth = [ring::Depth::fixed::<4>(), ring::Depth::fixed::<8>()];
    common::run::<common::Own<Key<false>, true>, _>(8, depth, |t| {
        for row in 0..8 {
            assert_eq!(t.open(), row);
            t.peer(row).bytes(b"i");
            t.lab.pass();
        }
        assert_eq!(t.lab.net.count(), 9);
        for wake in &t.lab.work.host.wakes {
            wake.wake();
        }
        // three answers leave room for one entry
        t.lab.work.host.push = vec![b'a'; 3];
        t.lab.pass();
        assert_eq!(t.lab.work.host.turns, 8 + 3);
        assert!(!t.lab.work.bell.is_empty());
        t.lab.pass();
        assert_eq!(t.lab.work.host.turns, 8 + 8);
        t.lab.time(60_002);
        for _ in 0..20 {
            t.lab.pass();
            if t.lab.work.host.ends.len() == 8 && t.lab.net.count() == 2 {
                break;
            }
            let now = t.lab.now;
            let work = &mut t.lab.work;
            assert!(work.kinds.rest(now, &mut work.host).is_past(now));
        }
        assert_eq!(t.lab.work.host.ends, [io::Cause::Late; 8]);
        assert_eq!(t.lab.net.count(), 2);
        t.lab.pass();
        assert_eq!(
            t.asked()
                .iter()
                .filter(|&&op| op == play::What::Close)
                .count(),
            8
        );
    });
}

struct Five(Option<usize>);

impl<'d> io::Protocol<'d> for Five {
    type Host = common::Host<Vec<u8>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(None)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { io: wire, host, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        let input = &mut wire.input;
        let at = input.bytes().as_ptr().addr();
        let base = self.0.get_or_insert(at);
        if host.0.len() == 5 {
            assert_eq!(at, *base + 5);
        }
        if let Some(group) = input.take(5) {
            host.0.extend_from_slice(group);
            assert_eq!(wire.input.bytes().as_ptr().addr(), at + 5);
        }
        Ok(io::Step::Rest.into())
    }
}

#[test]
fn packed() {
    common::run::<common::Own<Five, true>, _>(1, DEPTH, |t| {
        t.open();
        let data: Vec<_> = (0..200).collect();
        let (mut next, mut space) = (0, 16);
        while next < data.len() {
            assert_eq!(t.peer(0).room(), space);
            let n = space.min(7).min(data.len() - next);
            t.peer(0).bytes(&data[next..next + n]);
            t.lab.pass();
            next += n;
            let left = next % 5;
            space = if left == 0 || space == n {
                16 - left
            } else {
                space - n
            };
            assert_eq!(t.lab.work.host.0, data[..next - left]);
        }
        assert_eq!(t.peer(0).room(), 16);
        t.peer(0).bytes(&[0; 16]);
        t.lab.pass();
        assert_eq!(t.peer(0).room(), 15);
    });
}

#[test]
fn rests() {
    common::run::<common::Own<Key<false>, false>, _>(1, DEPTH, |t| {
        t.open();
        t.peer(0).bytes(b"n");
        t.lab.pass();
        for day in [0, 30, 365] {
            t.lab.time(day * 86_400_000);
            assert_eq!(t.lab.pass(), timer::Span::NEVER);
            assert_eq!(t.peer(0).room(), 16);
        }
        assert_eq!(
            t.asked(),
            [play::What::Recv, play::What::Poll, play::What::Recv]
        );
        t.peer(0).bytes(b"t");
        t.lab.pass();
        t.lab.time(365 * 86_400_000 + 21);
        t.lab.pass();
        assert_eq!(t.lab.work.host.ends, [io::Cause::Late]);
    });
}

#[test]
fn lazy() {
    let depth = [ring::Depth::fixed::<128>(); 2];
    common::run::<common::Own<Key<false>, true>, _>(1000, depth, |t| {
        t.fill(3);
        let page = t.peer(2).span(play::What::Recv);
        for row in [1, 0] {
            t.peer(row).bytes(b"");
            t.lab.pass();
        }
        for _ in 0..100 {
            use libc::ECONNABORTED;
            // a failed accept frees a row for the one that closes
            t.peer(3).fail(play::What::Accept, ECONNABORTED);
            t.peer(2).bytes(b"");
            t.lab.pass();
            assert_eq!(t.open(), 2);
            assert_eq!(t.peer(2).span(play::What::Recv), page);
        }
        t.peer(2).bytes(b"");
        t.lab.pass();
        assert_eq!(dope_test::Told::said(), ["info made"; 2]);
        assert_eq!(t.gauge.said.come.get(), 103);
        let gone = t.gauge.said.gone.borrow();
        assert_eq!(&gone[..3], [1, 0, 2]);
        assert!(gone[3..].iter().copied().eq(3..103));
        assert_eq!(t.lab.work.host.ends, [io::Cause::Peer; 103]);
    });
}

struct Early;

impl<'d> io::Protocol<'d> for Early {
    type Host = common::Host<Vec<bool>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn { host, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, queue::Full> {
        use dope_manifold::io::Tide;
        let Some(&mut [byte]) = wire.input.take(1) else {
            return Ok(io::Step::Read.into());
        };
        host.0.push(wire.out.tide() == Tide::Clear);
        match byte {
            b'l' => {
                use dope_manifold::io::Text;
                use o3::data::bytes::Rest;
                let mut rest = Rest::from(LOAD);
                let _ = wire.out.send(Text::Load(&mut rest));
                assert!(rest.as_ref().len() < LOAD.len());
            }
            b's' => wire.out.space().put(b"short")?,
            _ => {}
        }
        host.0.push(wire.out.tide() == Tide::Clear);
        Ok(io::Step::Read.into())
    }
}

fn early<P>(first: &[u8], next: &[u8])
where
    P: for<'d> io::Protocol<'d, Hold = (), Host = common::Host<Vec<bool>>>,
{
    common::run::<common::Own<P, true>, _>(1, DEPTH, |t| {
        t.open();
        for bytes in [first, next] {
            t.peer(0).bytes(bytes);
            t.lab.pass();
        }
        assert_eq!(t.lab.work.host.0, [true, false, false, false]);
        while t.peer(0).is_flying(play::What::Send) {
            t.peer(0).sent(usize::MAX);
            t.lab.pass();
        }
        t.peer(0).bytes(next);
        t.lab.pass();
        assert_eq!(t.lab.work.host.0[4..], [true, true]);
    });
}

#[test]
fn sent() {
    for byte in [b"l", b"s"] {
        use crate::wrap::layers::{Tls, wrap};
        early::<Early>(byte, b"?");
        early::<Tls<Early>>(&wrap(byte, 1), &wrap(b"?", 1));
    }
}
