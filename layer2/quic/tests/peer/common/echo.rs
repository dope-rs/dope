use crate::common::odd;
use dope::{timer, wake};
use dope_manifold::{io, keep, post, worker};
use dope_quic::{app, codec, endpoint, stream};
use dope_sys::socket::addr;
use std::{collections, ops};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Place {
    pub(crate) address: addr::Internet,
    pub(crate) ticket: Option<[u8; 31]>,
}

impl app::Path for Place {
    const HEAD: usize = 31;

    fn read(address: addr::Internet, bytes: &[u8]) -> Option<(Self, usize)> {
        if bytes.first()? & 0x40 != 0 {
            let ticket = None;
            return Some((Self { address, ticket }, 0));
        }
        let ticket = Some(*bytes.first_chunk()?);
        Some((Self { address, ticket }, 31))
    }

    fn head(&self) -> &[u8] {
        self.ticket.as_ref().map_or(&[], |ticket| ticket)
    }

    fn address(&self) -> addr::Internet {
        self.address
    }

    fn is_near(&self, other: &Self) -> bool {
        self.address.is_near(&other.address)
    }
}

#[derive(Default)]
pub(crate) struct Task {
    say: Option<Vec<u8>>,
    said: usize,
    got: Vec<u8>,
    odd: odd::Work,
}

pub(crate) type Slot = keep::Slot<keep::Plain<Task>, stream::Flow>;

pub(crate) struct Client<'d> {
    wake: Option<wake::Wake<'d>>,
    pub(crate) asks: collections::VecDeque<Vec<u8>>,
    pub(crate) dir: stream::Dir,
}

#[derive(Default)]
pub(crate) struct Mode {
    /// how many more bytes an S asks `Room::near` for
    pub(crate) near: Option<usize>,
    pub(crate) flood: bool,
    pub(crate) mail: u32,
    pub(crate) alarm: Option<timer::Tick>,
    /// bytes a stream reads at each turn, instead of the echo
    pub(crate) reads: Option<collections::VecDeque<usize>>,
    /// a reset stream keeps its work until the next turn
    pub(crate) stays: bool,
    /// receive window a stream sets at each turn
    pub(crate) window: Option<u32>,
}

/// input of a stream at a turn under `Mode::reads`
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Saw {
    pub(crate) id: stream::Id,
    pub(crate) bytes: Vec<u8>,
    pub(crate) ended: bool,
    /// arrival time and time of the turn
    pub(crate) times: [timer::Tick; 2],
}

pub(crate) struct Host<'d> {
    pub(crate) stock: keep::Stock<Slot>,
    pub(crate) client: Client<'d>,
    pub(crate) answers: Vec<Vec<u8>>,
    pub(crate) opened: [u32; 2],
    pub(crate) closed: Vec<String>,
    pub(crate) mode: Mode,
    pub(crate) odd: odd::Odd<'d>,
    pub(crate) notes: Notes,
}

/// events at our server
#[derive(Default)]
pub(crate) struct Notes {
    /// streams reset by the peer
    pub(crate) resets: Vec<stream::Id>,
    pub(crate) saw: Vec<Saw>,
    /// the peer's path at the last turn
    pub(crate) place: Option<Place>,
    /// received datagrams
    pub(crate) mails: Vec<Vec<u8>>,
    pub(crate) tally: endpoint::Tally,
}

impl worker::Host for Host<'_> {
    type Log = dope_test::Told;
}

impl Host<'_> {
    pub(crate) fn new() -> Self {
        Self {
            stock: keep::Stock::new(1000),
            client: Client {
                wake: None,
                asks: collections::VecDeque::new(),
                dir: stream::Dir::Bi,
            },
            answers: Vec::new(),
            opened: [0; 2],
            closed: Vec::new(),
            mode: Mode::default(),
            odd: odd::Odd::default(),
            notes: Notes::default(),
        }
    }
}

impl Client<'_> {
    pub(crate) fn ask(&mut self, bytes: &[u8]) {
        self.asks.push_back(bytes.to_vec());
        if let Some(wake) = self.wake {
            wake.wake();
        }
    }
}

impl keep::Lent<Slot> for Host<'_> {
    fn stock(&mut self) -> &mut keep::Stock<Slot> {
        &mut self.stock
    }
}

/// L pours KiB, S writes KiB through space, D likewise once rung, SS puts twice, SP puts then pours, E fails
pub(crate) struct Echo<const WIDE: bool> {
    asked: Vec<(stream::Id, Vec<u8>)>,
}

pub(crate) struct Pace;

impl io::Pace for Pace {
    const IDLE: timer::Span = timer::Span::ms(600_000);
    const READ: timer::Span = Self::IDLE;
    const WAIT: timer::Span = Self::IDLE;
    const SEND: timer::Span = Self::IDLE;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 256;
}

pub(crate) fn answer(ask: &[u8]) -> Vec<u8> {
    let count = match ask {
        [b'L' | b'S' | b'D', digits @ ..] => {
            use std::str::from_utf8;
            from_utf8(digits).ok().and_then(|n| n.parse::<usize>().ok())
        }
        _ => None,
    };
    match count {
        Some(count) => (0..count * 1024).map(|i| ((i * 31) >> 3) as u8).collect(),
        None => ask.to_vec(),
    }
}

fn put<'w, L, O: io::Out<'w, L>>(
    out: &mut O,
    near: Option<usize>,
    part: &[u8],
) -> Result<usize, io::Step> {
    let first = match part {
        [b'S', b'S' | b'P', ..] => &part[..part.len() / 2],
        _ => part,
    };
    let said = match near {
        Some(more) => out.near(first.len() + more).put(first),
        None => out.space().put(first),
    };
    if said.is_err() {
        return Err(out.tide().full());
    }
    let rest = &part[first.len()..];
    let mut more = 0;
    if let [_, b'P', ..] = part {
        let _ = out.send(io::Text::Bytes(rest, &mut more));
    } else if out.space().put(rest).is_ok() {
        more = rest.len();
    }
    Ok(first.len() + more)
}

impl<'d, const WIDE: bool> io::Protocol<'d> for Echo<WIDE> {
    type Host = Host<'d>;
    type Hold = app::Hold;
    type Work = keep::Plain<Task>;
    type Load = &'d [u8];
    type Error = codec::Varint;

    const RX: usize = 4096;
    const TX: usize = 4096;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(host: &mut Host<'d>, hold: &mut app::Hold, _: io::Origin<'_>) -> Self {
        host.opened[hold.side as usize] += 1;
        Self { asked: Vec::new() }
    }

    fn lost(
        &mut self,
        _: &mut app::Hold,
        _: &mut Self::Work,
        host: &mut Host<'d>,
    ) -> ops::ControlFlow<()> {
        if host.mode.stays {
            ops::ControlFlow::Continue(())
        } else {
            ops::ControlFlow::Break(())
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        turn: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, codec::Varint> {
        let io::Turn {
            hold,
            work,
            host,
            io: pipe,
        } = turn;
        let keep::Plain(task) = work.keep();
        let client = hold.side == stream::Side::Client;
        if !client && let Some(window) = host.mode.window {
            hold.window = window;
        }
        let count = pipe.input.bytes().len();
        if !client && let Some(reads) = &mut host.mode.reads {
            let most = reads.pop_front().unwrap_or(0).min(count);
            let bytes = pipe.input.bytes().to_vec();
            pipe.input.take(most);
            use dope_manifold::io::Seen;
            let Seen {
                now, landed, ended, ..
            } = pipe.seen;
            let (id, times) = (hold.id, [landed.unwrap_or(now), now]);
            host.odd.rings.push(pipe.seen.wake());
            host.notes.saw.push(Saw {
                id,
                bytes,
                ended,
                times,
            });
            return Ok(if ended && most == count {
                io::Step::Close.into()
            } else {
                io::Step::Read.into()
            });
        }
        if !client {
            task.odd.hear(pipe.input.bytes());
        }
        if let b'T' | b'W' | b'X' = task.odd.kind {
            return Ok(host.odd.turn(&mut task.odd, hold, pipe).into());
        }
        if let Err(step) = task.odd.read(pipe, &mut task.got, count) {
            return Ok(step.into());
        }
        if task.say.is_none() {
            if client {
                let at = self.asked.iter().position(|(id, _)| *id == hold.id);
                task.say = at.map(|at| self.asked.swap_remove(at).1);
            } else if pipe.seen.ended {
                task.say = Some(answer(&task.got));
                if let [b'D', b'0'..=b'9', b'0'..=b'9'] = task.got[..] {
                    host.odd.rings.push(pipe.seen.wake());
                    return Ok(io::Step::Wait.into());
                }
            }
        }
        if let Some(say) = &task.say {
            while task.said < say.len() {
                let said = if !client && let Some(b'S' | b'D') = task.got.first() {
                    let rest = &say[task.said..];
                    let part = &rest[..rest.len().min(<Self as io::Protocol>::TX)];
                    let count = put(&mut pipe.out, host.mode.near, part);
                    count.map(|count| task.said += count)
                } else {
                    pipe.out.send(io::Text::Bytes(say, &mut task.said))
                };
                if let Err(step) = said {
                    return Ok(step.into());
                }
            }
            pipe.out.fin();
        }
        if !client && task.got == b"E" {
            assert!(pipe.out.space().put(&[1; 1000]).is_ok());
            let _ = pipe.out.send(io::Text::Bytes(&[2; 1000], &mut 0));
            return Err(6u8.into());
        }
        if !pipe.seen.ended {
            return Ok(io::Step::Read.into());
        }
        if client {
            use std::mem::take;
            host.answers.push(take(&mut task.got));
        }
        Ok(io::Step::Close.into())
    }
}

impl<'d, const WIDE: bool> app::App<'d> for Echo<WIDE> {
    type Path = Place;
    type Pace = Pace;
    const STREAMS: [u16; 2] = if WIDE { [100, 0] } else { [8, 3] };
    const DATA: [u32; 2] = if WIDE {
        [16_384, 32_768]
    } else {
        [4096, 65_536]
    };
    const DATAGRAM: u16 = 1200;
    const MTU: u16 = if WIDE { 8952 } else { 1452 };
    /// the wide one lets nobody go for a newcomer
    const HELD: bool = WIDE;

    fn tally<'h>(host: &'h mut Host<'d>) -> Option<&'h mut endpoint::Tally>
    where
        'd: 'h,
    {
        Some(&mut host.notes.tally)
    }

    fn run<I: post::Post<'d>>(
        &mut self,
        host: &mut Host<'d>,
        conn: &mut app::Conn<'_, 'd, Self, I>,
    ) -> Result<timer::Due, io::Step> {
        if conn.side() == stream::Side::Client {
            host.client.wake = Some(conn.wake());
            while let Some(ask) = host.client.asks.pop_front() {
                let dir = host.client.dir;
                let Some(id) = conn.open(host, dir) else {
                    host.client.asks.push_front(ask);
                    break;
                };
                self.asked.push((id, ask));
            }
            if host.mode.flood {
                loop {
                    let size = conn.room();
                    let mut space = conn.datagram(size)?;
                    assert!(space.put(&vec![1; size]).is_ok());
                }
            }
        }
        if conn.side() == stream::Side::Server {
            host.notes.place = Some(*conn.path());
        }
        while conn.side() == stream::Side::Server && host.mode.mail != 0 {
            let mut space = conn.datagram(100)?;
            assert!(space.put(&[2; 100]).is_ok());
            host.mode.mail -= 1;
        }
        if let Some(at) = host.mode.alarm {
            let now = conn.now();
            let left = at.ns().saturating_sub(now.ns()) / 1_000_000;
            if left != 0 {
                return Ok(now.after(timer::Span::ms(left)));
            }
            host.mode.alarm = None;
        }
        Ok(timer::Due::NONE)
    }

    fn datagram(
        &mut self,
        host: &mut Host<'d>,
        _: timer::Tick,
        bytes: &mut [u8],
    ) -> Result<(), codec::Varint> {
        host.notes.mails.push(bytes.to_vec());
        Ok(())
    }

    fn reset(
        &mut self,
        host: &mut Host<'d>,
        _: timer::Tick,
        id: stream::Id,
        _: codec::Varint,
    ) -> Result<(), codec::Varint> {
        host.notes.resets.push(id);
        Ok(())
    }

    fn code(cause: io::Cause<&codec::Varint>) -> codec::Varint {
        match cause {
            io::Cause::Protocol(code) => *code,
            io::Cause::Late => 77u8.into(),
            _ => codec::Varint::ZERO,
        }
    }

    fn closed(
        _: Option<Self>,
        host: &mut Host<'d>,
        hold: &app::Hold,
        how: app::Closed<codec::Varint>,
    ) -> ops::ControlFlow<()> {
        host.closed.push(format!("{:?} {how:?}", hold.side));
        ops::ControlFlow::Continue(())
    }
}
