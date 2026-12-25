use crate::{app, stream};
use dope::{random, timer};
use dope_manifold::{conn, desk, io, keep, post};
use dope_sys::socket::addr;
use dope_tls::rustls::{self, pki_types};

mod caller;
mod dials;
mod door;
mod line;
mod link;
mod names;
pub(crate) mod net;
mod reset;
mod rows;
mod seats;
mod shared;
mod start;
mod turn;
mod worker;

pub use caller::Caller;
pub(crate) use link::Link;
pub use reset::Reset;
pub use start::Start;
pub use worker::Worker;

/// configuration of an endpoint
pub struct Plan<'d, P> {
    pub seed: random::Seed,
    /// this worker's number, and the worker count
    pub worker: Worker,
    pub serve: Option<Serve>,
    pub dial: Option<Dial<'d, P>>,
    /// what its guests may fill, `None` if it only dials
    pub purse: Option<&'d conn::Purse>,
}

/// settings for incoming connections
pub struct Serve {
    pub tls: dope_tls::Door,
    pub reset: Reset,
}

/// whom an endpoint calls from its start on, see [`Endpoint::dial`]
pub struct Dial<'d, P> {
    pub tls: rustls::ClientConfig,
    /// one connection is kept open to each
    pub targets: Vec<Target<'d, P>>,
    pub retry: desk::Retry,
}

pub struct Target<'d, P> {
    pub path: P,
    /// name its certificate must be valid for
    pub name: pki_types::ServerName<'d>,
    /// the worker to reach, if the target is an endpoint of this crate
    pub worker: Option<Worker>,
}

/// packets that no connection accepted
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Tally {
    /// undecryptable, duplicate or without a connection
    pub junk: u64,
    /// for another worker
    pub stray: u64,
    /// answered with a stateless reset
    pub resets: u64,
}

/// up to `ROWS` connections on one socket, each with up to `N` streams
pub struct Endpoint<'d, A: app::App<'d>, const N: usize, const ROWS: u32> {
    door: Option<door::Door>,
    dials: dials::Dials<'d, A::Path>,
    all: shared::Shared<'d>,
    window: Box<[u8]>,
    now: timer::Tick,
    cut: bool,
}

type Table<const N: usize> = stream::Table<[u64; N]>;
type Stream<'a, 'd, A> = keep::Stream<'a, 'd, A, stream::Flow>;
type Streams<'d, A, const N: usize> = keep::Streams<'d, A, stream::Flow, N>;
type Place<'d, A, const N: usize> = (keep::Plain<Option<Link<'d, A, N>>>, Streams<'d, A, N>);
type Peers<'d, A, const N: usize, const ROWS: u32> = keep::Table<Place<'d, A, N>, ROWS>;

fn until(at: u64, now: timer::Tick) -> timer::Due {
    const MILLI: u64 = 1_000_000;
    let left = at.div_ceil(MILLI).saturating_sub(now.ns() / MILLI + 1);
    now.after(timer::Span::ms(left))
}

fn peer<'a, 'd, A: app::App<'d>, const N: usize, const ROWS: u32>(
    work: &'a mut Peers<'d, A, N, ROWS>,
    at: u32,
) -> Option<&'a mut Link<'d, A, N>> {
    work.at(at)?.own.0.0.as_mut()
}

impl<'d, A: app::App<'d>, const N: usize, const ROWS: u32> Endpoint<'d, A, N, ROWS> {
    /// memory of one connection with one stream
    pub const SEAT: u64 = {
        use dope_manifold::keep::Slot;
        let first = Slot::<A::Work, stream::Flow>::SIZE;
        (size_of::<Place<'d, A, N>>() + (5 << 10) + first) as u64
    };

    pub fn new(plan: Plan<'d, A::Path>) -> Result<Self, Start> {
        use crate::{
            endpoint::{
                line::{Line, Links, Pages},
                names::Names,
                seats::Seats,
            },
            packet::Seal,
        };
        const {
            use crate::path::Width;
            assert!(N <= 128 && N >= A::STREAMS[0] as usize + A::STREAMS[1] as usize);
            assert!(N >= A::DIAL.streams[0] as usize + A::DIAL.streams[1] as usize);
            assert!(A::MTU as usize >= Width::LEAST as usize + <A::Path as app::Path>::HEAD);
            assert!(A::MTU as usize <= Width::MOST as usize + <A::Path as app::Path>::HEAD);
            assert!(A::TX > 0 && A::TX <= u32::MAX as usize);
            assert!(A::DATA[0] > 0 && A::DATA[0] <= A::DATA[1] && A::RX <= A::DATA[0] as usize);
            let [stream, whole] = A::DIAL.data;
            assert!(stream > 0 && stream <= whole && A::RX <= stream as usize);
        }
        let serve = plan.serve.as_ref();
        if serve.is_some_and(|serve| serve.tls.as_ref().alpn_protocols.is_empty()) {
            return Err(Start::Alpn);
        }
        let mut dials = dials::Dials::NEW;
        if let Some(Dial {
            tls,
            targets,
            retry,
        }) = plan.dial
        {
            let caller = Caller::try_from(tls)?;
            for target in targets {
                dials.call(target, caller.clone(), Some(retry));
            }
        }
        let (tls, reset) = match plan.serve {
            Some(Serve { tls, reset }) => {
                use crate::tls::Fit;
                (Some(Fit::try_from(tls).map_err(Start::Tls)?), Some(reset))
            }
            None => (None, None),
        };
        let mut names = Names::new::<ROWS>(plan.worker, reset, plan.seed).map_err(Start::Memory)?;
        let mut door = None;
        if let Some(tls) = tls {
            door = Some(door::Door::new(tls, &mut names));
        }
        let (mut most, mut purse) = (ROWS, conn::Ranks::NONE);
        if let Some(own) = plan.purse {
            use crate::tls::Hand;
            let paid = own.buy(u64::from(ROWS) * Self::SEAT) / Self::SEAT;
            if door.is_some() && !own.is_ample(Hand::COST) {
                return Err(Start::Room);
            }
            (most, purse) = (paid.max(1) as u32, own.ranks(ROWS));
        }
        Ok(Self {
            door,
            dials,
            all: shared::Shared {
                names,
                pages: Pages::default(),
                seal: Seal::new().map_err(Start::Crypto)?,
                purse,
                knocks: Line::default(),
                links: Links::NEW,
                seats: Seats::new(most),
                resets: 0,
            },
            window: vec![0; A::TX].into_boxed_slice(),
            now: timer::Tick::now(),
            cut: false,
        })
    }

    /// the same for another application over these paths
    pub(crate) fn of<B: app::App<'d, Path = A::Path>>(self) -> Endpoint<'d, B, N, ROWS> {
        const { assert!(A::TX == B::TX) }
        let Self {
            door,
            dials,
            all,
            window,
            now,
            cut,
        } = self;
        Endpoint {
            door,
            dials,
            all,
            window,
            now,
            cut,
        }
    }

    /// calls a target in the next turn, once or by `retry` for as long as it is lost; its number is `Hold::dial`
    pub fn dial(
        &mut self,
        target: Target<'d, A::Path>,
        caller: Caller,
        retry: Option<desk::Retry>,
    ) -> u32 {
        self.dials.call(target, caller, retry)
    }

    /// gives up a call, and the connection that has come of it
    pub fn quit<M: post::Post<'d>>(
        &mut self,
        (work, host): (&mut <Self as post::Courier<'d>>::Work, &mut A::Host),
        wire: &mut post::Wire<'d, M>,
        dial: u32,
    ) {
        use crate::{app::Closed, codec::Varint};
        let Some(row) = self.dials.quit(dial) else {
            return;
        };
        let own = self;
        let mut rows = rows::Rows {
            own,
            work,
            host,
            wire,
        };
        rows.over(row, Closed::Local(Varint::ZERO));
    }

    /// a datagram that has come by another road than the socket
    pub fn hear<M: post::Post<'d>>(
        &mut self,
        (work, host): (&mut <Self as post::Courier<'d>>::Work, &mut A::Host),
        wire: &mut post::Wire<'d, M>,
        (from, bytes): (addr::Internet, &mut [u8]),
    ) {
        self.land(host, wire.pass.now);
        let own = self;
        let rows = rows::Rows {
            own,
            work,
            host,
            wire,
        };
        turn::Turn { rows }.packet(from, bytes);
    }

    fn land(&mut self, host: &mut A::Host, now: timer::Tick) {
        if self.now != now {
            self.now = now;
            A::land(host, now);
        }
    }
}

impl<'d, A: app::App<'d>, const N: usize, const ROWS: u32> post::Courier<'d>
    for Endpoint<'d, A, N, ROWS>
{
    type Host = A::Host;
    type Work = Peers<'d, A, N, ROWS>;
    const RX: usize = A::MTU as usize;
    const TX: usize = A::MTU as usize;
    const UNITS: u32 = <A::Pace as io::Pace>::UNITS;

    fn packet<M: post::Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut A::Host,
        packet: &mut post::Packet<'_, 'd>,
        wire: &mut post::Wire<'d, M>,
    ) -> Option<post::Way> {
        self.hear((work, host), wire, (packet.from, packet.bytes()));
        None
    }

    fn turn<M: post::Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut A::Host,
        wire: &mut post::Wire<'d, M>,
    ) -> Result<(), io::Step> {
        self.land(host, wire.pass.now);
        let own = self;
        let rows = rows::Rows {
            own,
            work,
            host,
            wire,
        };
        turn::Turn { rows }.flush()
    }

    fn ranks(&self) -> conn::Ranks<'d> {
        self.all.purse
    }

    fn due(&self, work: &Self::Work) -> timer::Due {
        if self.cut {
            return self.now.after(timer::Span::ZERO);
        }
        work.due().min(self.dials.due)
    }

    fn refused(
        &mut self,
        work: &mut Self::Work,
        _: &mut A::Host,
        post::Refused { owner, held, why }: post::Refused<'_>,
    ) {
        use dope_sys::ring::Packet;
        if matches!(why, Packet::Large(_))
            && let Some(mut member) = work.at(owner)
            && let Some(peer) = &mut member.own.0.0
        {
            let net = &mut peer.own.net;
            net.packets.refused(held, &mut net.road, self.now);
            member.call();
            self.cut = true;
        }
    }
}
