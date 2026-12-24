use dope::{timer, wake};
use dope_manifold::{io, keep};
use std::mem;

const KEY: u8 = 0xa7;
const MOST: usize = 254;

/// `bytes` in frames of `size` at the most, as `Tls` reads them
pub(crate) fn wrap(bytes: &[u8], size: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len() + 2 * bytes.len().div_ceil(size));
    for part in bytes.chunks(size) {
        out.push(part.len() as u8);
        out.extend(part.iter().map(|b| b ^ KEY));
        out.push(part.iter().copied().fold(0u8, u8::wrapping_add));
    }
    out
}

/// the payload of frames written by `Tls`
pub(crate) fn plain(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    let mut rest = bytes;
    while let Some((&len, body)) = rest.split_first() {
        let (part, tail) = body.split_at(len as usize);
        let start = out.len();
        out.extend(part.iter().map(|b| b ^ KEY));
        assert_eq!(
            tail[0],
            out[start..].iter().copied().fold(0u8, u8::wrapping_add)
        );
        rest = &tail[1..];
    }
    out
}

#[derive(Default)]
pub(crate) struct Count {
    pub(crate) read: usize,
    pub(crate) wrote: usize,
    pub(crate) direct: usize,
}

pub(crate) struct Tls<P> {
    pub(crate) inner: P,
    pub(crate) count: Count,
    open: usize,
    more: bool,
    moved: bool,
}

struct Cipher<'a, I> {
    top: io::Within<'a, I, (), 1, 1>,
    count: &'a mut Count,
    done: &'a mut usize,
    sum: &'a mut u8,
}

impl Count {
    fn byte(&mut self, sum: &mut u8, byte: u8) -> u8 {
        self.read += 1;
        *sum = sum.wrapping_add(byte);
        self.wrote += 1;
        byte ^ KEY
    }
}

impl<'d, I: io::Io<'d, Peer = ()>> io::Io<'d> for Cipher<'_, I> {
    type Peer = ();
    type Brand = I::Brand;
    type Load = I::Load;
    type Room<'r>
        = io::Space<'r, Self::Brand>
    where
        Self: 'r;

    fn now(&self) -> timer::Tick {
        self.top.now()
    }

    fn landed(&self) -> timer::Tick {
        self.top.landed()
    }

    fn wake(&self) -> wake::Wake<'d> {
        self.top.wake()
    }

    fn is_ended(&self) -> bool {
        self.top.is_ended()
    }

    fn taken(&self) -> u32 {
        self.top.taken()
    }

    fn spend(&mut self) -> Result<(), io::Stall<Self::Brand>> {
        self.top.spend()
    }

    fn parts(&mut self, (): ()) -> (io::Input<'_>, io::Space<'_, Self::Brand>) {
        self.top.split(())
    }

    fn fin(&mut self) {
        self.top.fin();
    }

    fn pour(&mut self, (): (), bytes: &[u8]) -> Result<usize, io::Stall<Self::Brand>> {
        let mut space = self.top.space();
        let n = bytes.len().min(space.left());
        space.fits(n.max(usize::from(!bytes.is_empty())) as u32)?;
        use o3::data::bytes::write::Scribe as _;
        let mut out = space.lend().window();
        for &byte in &bytes[..n] {
            assert!(out.put([self.count.byte(self.sum, byte)]).is_ok());
        }
        out.keep();
        self.count.direct += n;
        *self.done += n;
        Ok(n)
    }
}

impl<'d, P: io::Protocol<'d>> io::Protocol<'d> for Tls<P> {
    type Host = P::Host;
    type Hold = P::Hold;
    type Work = (keep::Plain<keep::Message>, P::Work);
    type Load = P::Load;
    type Error = P::Error;

    const RX: usize = P::RX + 2;
    const TX: usize = P::TX + 2;
    const DUPLEX: bool = P::DUPLEX;
    const FIRST: bool = P::FIRST;

    fn open(host: &mut P::Host, hold: &mut P::Hold, from: io::Origin) -> Self {
        Self {
            inner: P::open(host, hold, from),
            count: Count::default(),
            open: 0,
            more: false,
            moved: false,
        }
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        turn: dope_manifold::io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, P::Error> {
        let dope_manifold::io::Turn {
            mut io,
            host,
            hold,
            work,
        } = turn;
        let (message, work) = work.keep();
        loop {
            let mut input = io.input();
            if (self.open == 0 || self.more) && !input.is_empty() {
                let skip = self.open + usize::from(self.more);
                let Some(&len) = input.bytes().get(skip) else {
                    return Ok(io.read());
                };
                let len = len as usize;
                if input.bytes().len() < skip + len + 2 {
                    return Ok(io.read());
                }
                let start = skip + 1 - self.open;
                if self.more {
                    input.get_mut().copy_within(..self.open, start);
                    self.more = false;
                }
                assert!(input.take(start).is_some());
                let bytes = &mut input.get_mut()[self.open..];
                let mut sum = 0u8;
                for byte in &mut bytes[..len] {
                    *byte ^= KEY;
                    sum = sum.wrapping_add(*byte);
                }
                assert_eq!(sum, bytes[len]);
                self.open += len;
            }
            let tag = usize::from(self.open != 0);
            let next = input.bytes().len() > self.open + tag;
            let mut frame = dope_manifold::io::Frame::new(self.open, MOST, io.is_ended() && !next);
            let mut done = 0;
            let mut sum = 0;
            let said = message.0.run(
                work,
                &mut self.inner,
                (&mut *hold, &mut *host),
                &mut Cipher {
                    top: frame.io(&mut io, ()).expect("open"),
                    count: &mut self.count,
                    done: &mut done,
                    sum: &mut sum,
                },
            )?;
            let mut full = false;
            if let Some((head, body, tail)) = frame.seal(&mut io, ()) {
                head[0] = body.len() as u8;
                for byte in &mut body[done..] {
                    *byte = self.count.byte(&mut sum, *byte);
                }
                tail[0] = sum;
                full = body.len() == MOST;
            }
            if frame.is_fin() {
                io.fin();
            }
            self.open -= frame.close(&mut io, ());
            if self.open == 0 && tag != 0 {
                assert!(io.input().take(1).is_some());
            }
            self.more = said.step() == dope_manifold::io::Step::Read && self.open != 0;
            self.moved |= said.is_moved();
            match said.step() {
                dope_manifold::io::Step::Read | dope_manifold::io::Step::Rest if next => {}
                dope_manifold::io::Step::Again(dope_manifold::io::Why::Room)
                    if full && io.space().left() > 2 => {}
                _ => return Ok(said.pass(io)),
            }
            if let Err(stall) = io.spend() {
                return Ok(io.again(stall).by(said.due()));
            }
        }
    }

    fn has_moved(&mut self, _: bool) -> bool {
        mem::take(&mut self.moved)
    }
}

pub(crate) struct Echo {
    pub(crate) seen: usize,
}

impl<'d> io::Protocol<'d> for Echo {
    type Host = keep::Stock<keep::Slot<keep::Plain<usize>, keep::Plain<u8>>>;
    type Hold = &'d [u8];
    type Work = keep::Plain<usize>;
    type Load = &'d [u8];
    type Error = dope_manifold::io::Why;
    const RX: usize = 256;
    const TX: usize = 256;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self { seen: 0 }
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        turn: dope_manifold::io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error> {
        let dope_manifold::io::Turn {
            mut io, work, hold, ..
        } = turn;
        let work = work.keep();
        if !hold.is_empty() {
            use o3::data::bytes::Rest;
            let mut rest = Rest::from(*hold);
            rest.take(work.0);
            let said = io.carry((), &mut rest);
            work.0 = hold.len() - rest.as_ref().len();
            return Ok(match said {
                Ok(()) => io.rest(),
                Err(stall) => io.again(stall),
            });
        }
        let (mut input, mut out) = io.split(());
        let n = input.bytes().len();
        if let Err(stall) = out.put(input.bytes()) {
            return Ok(io.again(stall));
        }
        assert!(input.take(n).is_some());
        work.0 += n;
        self.seen = work.0;
        if io.is_ended() {
            Ok(io.rest())
        } else {
            Ok(io.read())
        }
    }
}

pub(crate) struct Mux<P, const N: usize>(P, bool);

impl<P, const N: usize> io::Pace for Mux<P, N> {
    const WAIT: timer::Span = Self::READ;
    const SEND: timer::Span = Self::READ;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 1;
}

impl<'d, P: io::Protocol<'d>, const N: usize> io::Protocol<'d> for Mux<P, N>
where
    P::Host: keep::Lent<keep::Slot<P::Work, keep::Plain<u8>>>,
{
    type Host = P::Host;
    type Hold = P::Hold;
    type Work = keep::Streams<'d, P, keep::Plain<u8>, N>;
    type Load = P::Load;
    type Error = dope_manifold::io::Cause<P::Error>;

    const RX: usize = P::RX + 2;
    const TX: usize = P::TX + 2;
    const DUPLEX: bool = true;
    const FIRST: bool = P::FIRST;

    fn open(host: &mut P::Host, hold: &mut P::Hold, from: io::Origin) -> Self {
        Self(P::open(host, hold, from), false)
    }

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        turn: dope_manifold::io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error> {
        let dope_manifold::io::Turn {
            host,
            hold,
            work,
            mut io,
        } = turn;
        let work = work.keep();
        let now = io.now();
        let mut round = None;
        loop {
            let (stream, len) = if let Some(next) = &mut round {
                let Some(stream) = work.next(next) else {
                    return Ok(io.read().by(work.due()));
                };
                (stream, 0)
            } else {
                let mut input = io.input();
                let (name, len) = match input.bytes() {
                    &[name, len, ref rest @ ..] if rest.len() >= len as usize => (name, len),
                    _ => {
                        round = Some(work.round(now));
                        continue;
                    }
                };
                assert!(input.take(2).is_some());
                let at = work
                    .each()
                    .find_map(|(at, own)| (own.0 == name).then_some(at));
                let at = at.or_else(|| Some(work.open(keep::Plain(name), host)?.at));
                let Some(stream) = at.and_then(|at| work.at(at)) else {
                    return Ok(io.close());
                };
                (stream, len as usize)
            };
            let mut frame = dope_manifold::io::Frame::<2, 0>::new(len, 255, false);
            let link = frame
                .io(&mut io, ())
                .ok_or(dope_manifold::io::Cause::Layer)?;
            let said = match stream.live.turn::<Self, _>(&mut self.0, hold, host, link) {
                Ok(said) => said,
                Err(dope_manifold::io::Cause::Late) => {
                    let at = stream.at;
                    work.close(at, host);
                    continue;
                }
                Err(cause) => return Err(cause),
            };
            self.1 |= said.is_moved();
            if let Some((head, body, _)) = frame.seal(&mut io, ()) {
                *head = [stream.own.0, body.len() as u8];
            }
            assert_eq!(frame.close(&mut io, ()), len);
            if matches!(
                said.step(),
                dope_manifold::io::Step::Rest | dope_manifold::io::Step::Close
            ) {
                let at = stream.at;
                work.close(at, host);
            }
        }
    }

    fn has_moved(&mut self, _: bool) -> bool {
        mem::take(&mut self.1)
    }
}
