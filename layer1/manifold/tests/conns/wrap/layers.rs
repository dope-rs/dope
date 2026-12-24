use dope::{queue, timer};
use dope_manifold::{io, keep};
use o3::data::bytes;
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

/// encrypts what it copies, and leaves the rest to the end of the frame
struct Cipher<'a, 't, O> {
    top: io::Frame<'a, O, 1, 1>,
    count: &'t mut Count,
    done: &'t mut usize,
    sum: &'t mut u8,
}

impl Count {
    fn byte(&mut self, sum: &mut u8, byte: u8) -> u8 {
        self.read += 1;
        *sum = sum.wrapping_add(byte);
        self.wrote += 1;
        byte ^ KEY
    }
}

impl<'f, 'w, L: AsRef<[u8]> + Clone, O: io::Out<'w, L>> io::Out<'f, L> for Cipher<'_, '_, O> {
    fn space(&mut self) -> queue::Space<'_> {
        io::Out::<'f, L>::space(&mut self.top)
    }

    fn near(&mut self, most: usize) -> queue::Space<'_> {
        io::Out::<'f, L>::near(&mut self.top, most)
    }

    fn send(&mut self, mut text: io::Text<'_, 'f, L>) -> Result<(), io::Step> {
        let bytes = text.bytes();
        let space = io::Out::<'f, L>::space(&mut self.top);
        let n = bytes.len().min(space.spare());
        if n == 0 && !bytes.is_empty() {
            return Err(io::Out::<'f, L>::tide(self).full());
        }
        use o3::data::bytes::write::Scribe as _;
        let mut out = space.window();
        for &byte in &bytes[..n] {
            assert!(out.put([self.count.byte(self.sum, byte)]).is_ok());
        }
        out.keep();
        self.count.direct += n;
        *self.done += n;
        text.skip(n);
        if text.bytes().is_empty() {
            Ok(())
        } else {
            Err(io::Out::<'f, L>::tide(self).full())
        }
    }

    fn frame<const HEAD: usize>(
        &mut self,
        rest: &mut bytes::Rest<L>,
        most: usize,
    ) -> Result<(&mut [u8; HEAD], usize), queue::Full> {
        io::Text::Load(rest).frame(io::Out::<'f, L>::space(self), most)
    }

    fn tide(&mut self) -> io::Tide {
        io::Out::<'f, L>::tide(&mut self.top)
    }

    fn fin(&mut self) {
        io::Out::<'f, L>::fin(&mut self.top);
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

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, P::Error> {
        let io::Turn {
            io: wire,
            host,
            hold,
            work,
        } = turn;
        let (message, work) = work.keep();
        loop {
            let input = &mut wire.input;
            if (self.open == 0 || self.more) && !input.is_empty() {
                let skip = self.open + usize::from(self.more);
                let Some(&len) = input.bytes().get(skip) else {
                    return Ok(io::Step::Read.into());
                };
                let len = len as usize;
                if input.bytes().len() < skip + len + 2 {
                    return Ok(io::Step::Read.into());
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
            let ended = wire.seen.ended && !next;
            let (mut done, mut sum) = (0, 0);
            let mut top = io::Io {
                seen: io::Seen { ended, ..wire.seen },
                units: &mut *wire.units,
                input: wire.input.front(self.open).expect("open"),
                out: Cipher {
                    top: io::Frame::new(&mut wire.out, MOST),
                    count: &mut self.count,
                    done: &mut done,
                    sum: &mut sum,
                },
            };
            let site = (&mut *hold, &mut *host);
            let said = message.0.run(work, &mut self.inner, site, &mut top)?;
            let (at, frame) = (top.input.at(), top.out.top);
            let is_fin = frame.is_fin();
            let mut full = false;
            if let Some((head, body, tail)) = frame.seal() {
                head[0] = body.len() as u8;
                for byte in &mut body[done..] {
                    *byte = self.count.byte(&mut sum, *byte);
                }
                tail[0] = sum;
                full = body.len() == MOST;
            }
            if is_fin {
                wire.out.fin();
            }
            let took = (at - wire.input.at()) as usize;
            assert!(wire.input.take(took).is_some());
            self.open -= took;
            if self.open == 0 && tag != 0 {
                assert!(wire.input.take(1).is_some());
            }
            let io::Pause { step, due } = said.pause;
            self.more = step == io::Step::Read && self.open != 0;
            self.moved |= said.moved;
            match step {
                io::Step::Read | io::Step::Rest if next => {}
                io::Step::Room if full && wire.out.space().spare() > 2 => {}
                io::Step::Rest if !wire.input.is_empty() => return Ok(io::Step::Read.by(due)),
                step => return Ok(step.by(due)),
            }
            if wire.units.spend().is_err() {
                return Ok(io::Step::Spent.by(due));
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
    type Error = queue::Full;
    const RX: usize = 256;
    const TX: usize = 256;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Self::Host, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self { seen: 0 }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            io: wire,
            work,
            hold,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        let work = work.keep();
        if !hold.is_empty() {
            let mut rest = bytes::Rest::from(*hold);
            rest.take(work.0);
            let said = wire.out.send(io::Text::Load(&mut rest));
            work.0 = hold.len() - rest.as_ref().len();
            return Ok(said.err().unwrap_or(io::Step::Rest).into());
        }
        let n = wire.input.bytes().len();
        if wire.out.space().put(wire.input.bytes()).is_err() {
            return Ok(wire.out.tide().full().into());
        }
        assert!(wire.input.take(n).is_some());
        work.0 += n;
        self.seen = work.0;
        let step = if wire.seen.ended {
            io::Step::Rest
        } else {
            io::Step::Read
        };
        Ok(step.into())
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
    type Error = io::Cause<P::Error>;

    const RX: usize = P::RX + 2;
    const TX: usize = P::TX + 2;
    const DUPLEX: bool = true;
    const FIRST: bool = P::FIRST;

    fn open(host: &mut P::Host, hold: &mut P::Hold, from: io::Origin) -> Self {
        Self(P::open(host, hold, from), false)
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        let io::Turn {
            host,
            hold,
            work,
            io: wire,
        } = turn;
        let work = work.keep();
        let now = wire.seen.now;
        let mut round = None;
        loop {
            let (stream, len) = if let Some(next) = &mut round {
                let Some(stream) = work.next(next) else {
                    return Ok(io::Step::Read.by(work.due()));
                };
                (stream, 0)
            } else {
                let (name, len) = match wire.input.bytes() {
                    &[name, len, ref rest @ ..] if rest.len() >= len as usize => (name, len),
                    _ => {
                        round = Some(work.round(now));
                        continue;
                    }
                };
                assert!(wire.input.take(2).is_some());
                let at = work
                    .each()
                    .find_map(|(at, own)| (own.0 == name).then_some(at));
                let at = at.or_else(|| Some(work.open(keep::Plain(name), host, &wire.seen)?.at));
                let Some(stream) = at.and_then(|at| work.at(at)) else {
                    return Ok(io::Step::Close.into());
                };
                (stream, len as usize)
            };
            let mut link = io::Io {
                seen: io::Seen {
                    ended: false,
                    ..wire.seen
                },
                units: &mut *wire.units,
                input: wire.input.front(len).ok_or(io::Cause::Layer)?,
                out: io::Frame::<_, 2, 0>::new(&mut wire.out, 255),
            };
            let said = stream
                .live
                .turn::<Self, _>(&mut self.0, hold, host, &mut link);
            let (at, frame) = (link.input.at(), link.out);
            let said = match said {
                Ok(said) => said,
                Err(io::Cause::Late) => {
                    let at = stream.at;
                    work.close(at, host);
                    continue;
                }
                Err(cause) => return Err(cause),
            };
            self.1 |= said.moved;
            if let Some((head, body, _)) = frame.seal() {
                *head = [stream.own.0, body.len() as u8];
            }
            assert_eq!((at - wire.input.at()) as usize, len);
            assert!(wire.input.take(len).is_some());
            if matches!(said.pause.step, io::Step::Rest | io::Step::Close) {
                let at = stream.at;
                work.close(at, host);
            }
        }
    }

    fn has_moved(&mut self, _: bool) -> bool {
        mem::take(&mut self.1)
    }
}
