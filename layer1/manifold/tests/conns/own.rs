use crate::common;
use dope::{timer, wake};
use dope_manifold::{io, keep, worker};
use dope_sys::ring;
use dope_test::play;

pub(super) const DEPTH: [ring::Depth; 2] = [ring::Depth::fixed::<4>(), ring::Depth::fixed::<8>()];
pub(super) const LOAD: &[u8] = &[7; 100_000];

#[derive(Default)]
pub(super) struct Host<'d> {
    pub(super) turns: usize,
    pub(super) ends: Vec<io::Cause<io::Why>>,
    wakes: Vec<wake::Wake<'d>>,
    rung: Vec<u32>,
    push: Option<u8>,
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
    type Error = io::Why;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = BOTH;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            mut io, host, work, ..
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        host.turns += 1;
        let (mut input, mut out) = io.split(());
        if input.bytes().first() == Some(&b'?') {
            return Ok(io.read());
        }
        let Some(byte) = host.push.take().or_else(|| input.take(1).map(|b| b[0])) else {
            use dope_manifold::keep::Work;
            if let Work::Kept((_, table)) = work
                && table.waits() != 0
            {
                while let Some(member) = table.ready() {
                    host.rung.push(member.row());
                }
                io.wake().wake();
                return Ok(io.wait());
            }
            return Ok(io.rest());
        };
        host.seen.push(byte);
        match byte {
            b'f' => {
                let Err(stall) = out.put(&[1; 17]) else {
                    panic!("oversized output accepted")
                };
                assert_eq!(stall.why(), Self::Error::Never);
                Ok(io.again(stall))
            }
            b'n' => Ok(io.rest()),
            b'r' => Ok(io.read()),
            b't' => {
                let due = io.now().after(timer::Span::ms(20));
                Ok(io.rest().by(due))
            }
            b'i' => {
                host.wakes.push(io.wake());
                Ok(io.rest())
            }
            b'w' => {
                host.wakes.push(io.wake());
                let table = &mut work.keep().1;
                for _ in 0..3 {
                    let member = table.open(host).expect("work");
                    host.wakes.push(member.wake(io.wake()));
                }
                Ok(io.wait())
            }
            _ => {
                out.put(b"SECRET").map_err(|s| s.why())?;
                match byte {
                    b'x' => Err(Self::Error::Never),
                    b'c' => Ok(io.close()),
                    b'b' => {
                        let Err(stall) = out.put(&[0; 11]) else {
                            panic!("output accepted past the tail")
                        };
                        assert_eq!(stall.why(), Self::Error::Room);
                        Ok(io.again(stall))
                    }
                    _ => Ok(io.rest()),
                }
            }
        }
    }

    fn end(self, host: &mut Self::Host, cause: io::Cause<io::Why>) {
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
    type Error = io::Why;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(0)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn { mut io, host, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        while let Some(word) = io.input().take(4) {
            if host.0.is_empty() {
                self.0 = 40;
            }
            host.0.extend_from_slice(word);
        }
        while self.0 != 0 {
            match io.space().pour(&[b'l'; 40][..self.0]) {
                Ok(count) => self.0 -= count,
                Err(stall) => return Ok(io.again(stall)),
            }
        }
        Ok(io.read())
    }
}

/// reads one word per turn, and has more output than fits
struct Slow(usize);

impl<'d> io::Protocol<'d> for Slow {
    type Host = common::Host<Vec<u8>>;
    type Hold = ();
    type Work = ();
    type Load = &'d [u8];
    type Error = io::Why;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(40)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn { mut io, host, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        if let Some(word) = io.input().take(4) {
            host.0.extend_from_slice(word);
        }
        let mut gone = Ok(0);
        while self.0 != 0 && gone.is_ok() {
            gone = io.space().pour(&[b's'; 40][..self.0]);
            self.0 -= *gone.as_ref().unwrap_or(&0);
        }
        while !io.input().is_empty() {
            if let Err(stall) = io.spend() {
                return Ok(io.again(stall));
            }
        }
        Ok(match gone {
            Ok(_) => io.read(),
            Err(stall) => io.again(stall),
        })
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
            t.lab.work.host.push = Some(b'a');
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
    let depth = [ring::Depth::fixed::<2>(), ring::Depth::fixed::<8>()];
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
        t.lab.work.host.push = Some(b'a');
        t.lab.pass();
        assert_eq!(t.lab.work.host.turns, 8 + 1);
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
    type Error = io::Why;
    const RX: usize = 16;
    const TX: usize = 16;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self(None)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn { mut io, host, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        let mut input = io.input();
        let at = input.bytes().as_ptr().addr();
        let base = self.0.get_or_insert(at);
        if host.0.len() == 5 {
            assert_eq!(at, *base + 5);
        }
        if let Some(group) = input.take(5) {
            host.0.extend_from_slice(group);
            assert_eq!(io.input().bytes().as_ptr().addr(), at + 5);
        }
        Ok(io.rest())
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
    type Error = io::Why;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut (), _: io::Origin) -> Self {
        Self
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn { host, mut io, .. }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, io::Why> {
        let Some(&mut [byte]) = io.input().take(1) else {
            return Ok(io.read());
        };
        host.0.push(io.space().is_sent());
        match byte {
            b'l' => {
                use o3::data::bytes::Rest;
                let mut rest = Rest::from(LOAD);
                let _ = io.carry((), &mut rest);
                assert!(rest.as_ref().len() < LOAD.len());
            }
            b's' => io.space().put(b"short").map_err(|s| s.why())?,
            _ => {}
        }
        host.0.push(io.space().is_sent());
        Ok(io.read())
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
