use dope::{queue, timer, wake};
use dope_manifold::{
    chore, conn,
    desk::{self, disk},
    io, keep, post, worker,
};
use std::{collections, convert, fmt, net, num, ops, rc};

pub(super) const PAGE: usize = 16_384;
pub(super) const MB: usize = 1 << 20;
pub(super) const ROWS: u32 = 768;
pub(super) const WINDOWS: usize = 32;
const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(50), timer::Span::ms(1000));

#[derive(Debug, Default, PartialEq)]
pub(super) struct Stats {
    /// connections that timed out, by door
    pub(super) late: [usize; 2],
    pub(super) mail: usize,
    pub(super) ticks: usize,
}

pub(super) struct Host<'d> {
    pub(super) stats: Stats,
    pub(super) pool: desk::Desk<'d, Lane>,
    pub(super) disk: desk::Desk<'d, Files>,
    pub(super) bad: net::SocketAddr,
    pub(super) file: rc::Rc<dope::file::File>,
    pub(super) bytes: &'d [u8],
}

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, Lane> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Lane> {
        &mut self.pool
    }
}

impl<'d> desk::Lend<'d, Files> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, Files> {
        &mut self.disk
    }
}

pub(super) struct Beat;

impl<'d> chore::Chore<'d> for Beat {
    type Host = Host<'d>;
    type Work = ();
    type Out = convert::Infallible;

    fn turn(
        &mut self,
        (): &mut (),
        host: &mut Host<'d>,
        now: timer::Tick,
        _: wake::Wake<'d>,
    ) -> ops::ControlFlow<Self::Out, timer::Due> {
        host.stats.ticks += 1;
        ops::ControlFlow::Continue(now.after(timer::Span::ms(10)))
    }
}

/// echoes packets behind a head of 31 bytes
pub(super) struct Mail;

impl<'d> post::Courier<'d> for Mail {
    type Host = Host<'d>;
    type Work = keep::Table<keep::Plain<u16>, 4>;
    const RX: usize = 1200;
    const TX: usize = 1231;
    const UNITS: u32 = 64;

    fn packet<M: post::Post<'d>>(
        &mut self,
        peers: &mut Self::Work,
        host: &mut Host<'d>,
        packet: &mut post::Packet<'_, 'd>,
        _: &mut post::Wire<'d, M>,
    ) -> Option<post::Way> {
        while peers.count() < 4 {
            peers.open(host, timer::Due::NONE).expect("peer");
        }
        let [id, a, b, ..] = *packet.bytes() else {
            panic!("short")
        };
        let next = &mut peers.at(id.into()).expect("peer").own.0;
        assert_eq!(u16::from_be_bytes([a, b]), *next);
        *next += 1;
        host.stats.mail += 1;
        packet.lead(&[b'T'; 31]).expect("reserved head");
        let to = packet.from;
        Some(post::Way { to, flow: 0 })
    }
}

pub(super) enum Files {}

#[derive(Clone, Copy, Debug)]
pub(super) enum Fault {
    Desk(desk::Miss),
    File(dope_sys::file::Open),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use dope_sys::kernel::Error;
        match self {
            Self::Desk(cause) => cause.fmt(f),
            Self::File(cause) => Error::from(*cause).fmt(f),
        }
    }
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        Self::Desk(miss)
    }
}

impl From<dope_sys::file::Open> for Fault {
    fn from(cause: dope_sys::file::Open) -> Self {
        Self::File(cause)
    }
}

impl desk::Pool for Files {
    type Query = disk::Work;
    type Reply = disk::Reply;
    type Pin = convert::Infallible;
    type Own = ();
    type Fault = Fault;
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = PAGE as u32;
    const UP: usize = 0;
    const WARM: bool = false;
    const RETRY: desk::Retry = RETRY;
}

pub(super) struct Lane;

impl desk::Pool for Lane {
    type Query = u8;
    type Reply = [u8; 2];
    type Pin = ();
    type Own = ();
    type Fault = desk::Miss;
    const DEPTH: usize = 8;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const WARM: bool = false;
    const RETRY: desk::Retry = RETRY;
}

impl<'d> conn::Kind<'d> for Lane {
    type Protocol = Link<'d>;
    type Intake = conn::Own<2>;
    type Pace = Shop;
    type Door = desk::Dial<'d, Self>;
    const BESIDE: bool = true;
}

pub(super) struct Link<'d>(collections::VecDeque<desk::Tag<'d, Lane>>);

impl<'d> desk::Carry<'d, Lane> for Link<'d> {
    fn blame(cause: io::Cause<&queue::Full>) -> desk::Miss {
        assert_eq!(cause, io::Cause::Peer);
        desk::Miss::Lost
    }
}

impl<'d> io::Protocol<'d> for Link<'d> {
    type Host = Host<'d>;
    type Hold = desk::Lane<'d, Lane>;
    type Work = ();
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 64;
    const TX: usize = 64;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut Host<'d>, _: &mut Self::Hold, _: io::Origin) -> Self {
        Self(collections::VecDeque::new())
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        use dope_manifold::desk::Next;
        while let Some(pair) = wire.input.take(2) {
            let tag = self.0.pop_front().expect("order");
            tag.done(&mut host.pool, [pair[0], pair[1]]);
        }
        while let Some(Next::Query(pull)) = hold.pull(&mut host.pool, wire.seen.wake()) {
            let (tag, query) = pull.mark(usize::MAX);
            self.0.push_back(tag);
            wire.out.space().put(&[query])?;
        }
        let step = if wire.input.is_empty() {
            io::Step::Rest
        } else {
            io::Step::Read
        };
        Ok(step.into())
    }
}

/// commands of three bytes: an echo, a load, a question, a file
pub(super) struct Shop {
    door: u8,
    offset: usize,
}

impl io::Pace for Shop {
    const READ: timer::Span = timer::Span::ms(3000);
    const WAIT: timer::Span = Self::READ;
    const SEND: timer::Span = timer::Span::ms(2000);
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 32;
}

impl<'d> conn::Kind<'d> for Shop {
    type Protocol = Self;
    type Intake = conn::Pick<ROWS, WINDOWS>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 2>;
    const BESIDE: bool = false;
}

impl Shop {
    /// asks one of two groups; `how` may aim it elsewhere first
    fn ask<'d>(
        idle: desk::Idle<'_, 'd, Lane>,
        host: &mut Host<'d>,
        how: u8,
        id: u8,
        wake: wake::Wake<'d>,
    ) {
        let group = host.pool.group(usize::from(how != 0)).expect("group");
        let at = match how {
            // nobody listens there, and it is no ephemeral port that could dial itself
            1 => {
                use std::net::Ipv4Addr;
                Some((Ipv4Addr::LOCALHOST, 1).into())
            }
            2 => Some(host.bad),
            _ => None,
        };
        if let Some(at) = at {
            group.aim(&mut host.pool, &[(&at).into()], None);
        }
        idle.at(group).ask(&mut host.pool, wake, id);
    }

    fn reply(answer: &Result<[u8; 2], desk::Miss>, id: u8) -> [u8; 2] {
        match *answer {
            Ok(pair) => pair,
            Err(desk::Miss::Refused(code)) => {
                use libc::ECONNREFUSED;
                assert_eq!(num::NonZeroI32::from(code).get(), ECONNREFUSED);
                [b'!', id]
            }
            Err(desk::Miss::Lost) => [b'?', id],
            Err(miss) => panic!("{miss}"),
        }
    }
}

impl<'d> io::Protocol<'d> for Shop {
    type Host = Host<'d>;
    type Hold = ();
    type Work = (desk::Wait<'d, Lane>, desk::Wait<'d, Files>);
    type Load = &'d [u8];
    type Error = queue::Full;
    const RX: usize = 128;
    const TX: usize = PAGE + 3;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(_: &mut Host<'d>, _: &mut (), from: io::Origin) -> Self {
        Self {
            door: from.door,
            offset: 0,
        }
    }

    fn end(self, host: &mut Host<'d>, cause: io::Cause<queue::Full>) {
        assert_eq!(self.offset, 0, "{cause:?} within a file");
        assert!(!matches!(cause, io::Cause::Full | io::Cause::Protocol(_)));
        if let io::Cause::Native(code) = cause {
            use libc::{ECONNRESET, EPIPE};
            let code = num::NonZeroI32::from(code).get();
            assert!(matches!(code, ECONNRESET | EPIPE), "{cause:?}");
        }
        if cause == io::Cause::Late {
            host.stats.late[usize::from(self.door)] += 1;
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            work,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        use dope_manifold::desk::Look;
        let (lane, file) = work.keep();
        let wake = wire.seen.wake();
        let mut out = wire.out.space();
        let [op, a, b, ..] = *wire.input.bytes() else {
            let step = if wire.input.is_empty() {
                io::Step::Rest
            } else {
                io::Step::Read
            };
            return Ok(step.into());
        };
        match op {
            0..16 => out.put(&[op, a, b])?,
            b'm' => {
                wire.input.take(3).expect("command");
                use dope_manifold::io::Text;
                use o3::data::bytes::Rest;
                let mut load = Rest::from(host.bytes);
                let sent = wire.out.send(Text::Load(&mut load));
                sent.map_err(|_step| queue::Full)?;
                assert!(load.as_ref().is_empty());
                return Ok(io::Step::Rest.into());
            }
            b'q' => match lane.look(&host.pool) {
                Look::Idle(idle) => {
                    Self::ask(idle, host, a, b, wake);
                    return Ok(io::Step::Wait.into());
                }
                Look::Busy(_) => return Ok(io::Step::Wait.into()),
                Look::Done(answer, busy) => {
                    let reply = Self::reply(answer, b);
                    busy.end();
                    out.put(&reply)?;
                }
            },
            b'f' => match file.look(&host.disk) {
                Look::Idle(idle) => {
                    let query = disk::Work::Read {
                        file: host.file.clone(),
                        offset: self.offset as u64,
                        most: PAGE as u32,
                    };
                    idle.ask(&mut host.disk, wake, query);
                    return Ok(io::Step::Wait.into());
                }
                Look::Busy(_) => return Ok(io::Step::Wait.into()),
                Look::Done(answer, mut busy) => {
                    let Ok(disk::Reply::Count(count)) = answer else {
                        panic!("the disk failed")
                    };
                    assert_eq!(*count as usize, PAGE);
                    out.put(busy.take(PAGE))?;
                    busy.end();
                    self.offset += PAGE;
                    if self.offset < MB {
                        return Ok(io::Step::Room.into());
                    }
                    self.offset = 0;
                }
            },
            _ => panic!("command {op}"),
        }
        wire.input.take(3).expect("command");
        Ok(io::Step::Rest.into())
    }
}
