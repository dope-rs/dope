use crate::{app, stream};
use dope::{random, timer};
use dope_manifold::{desk, io, keep, post};
use dope_tls::rustls::{self, pki_types};

mod dials;
mod door;
mod link;
mod names;
pub(crate) mod net;
mod reset;
mod rows;
mod shared;
mod start;
mod store;
mod turn;
mod worker;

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
    /// bytes, half for streams and half for handshakes
    pub memory: usize,
}

/// settings for incoming connections
pub struct Serve {
    pub tls: dope_tls::Door,
    pub reset: Reset,
}

/// settings for outgoing connections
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
    pub fn new(plan: Plan<'d, A::Path>) -> Result<Self, Start> {
        use crate::{
            endpoint::{
                names::Names,
                store::{Line, Links, Pages, Purse, Store},
            },
            packet::Seal,
        };
        const {
            use crate::path::Width;
            assert!(N <= 128 && N >= A::STREAMS[0] as usize + A::STREAMS[1] as usize);
            assert!(A::MTU as usize >= Width::LEAST as usize + <A::Path as app::Path>::HEAD);
            assert!(A::MTU as usize <= Width::MOST as usize + <A::Path as app::Path>::HEAD);
            assert!(A::TX > 0 && A::TX <= u32::MAX as usize);
            assert!(A::DATA[0] > 0 && A::DATA[0] <= A::DATA[1] && A::RX <= A::DATA[0] as usize);
        }
        let serve = plan
            .serve
            .as_ref()
            .map(|serve| &serve.tls.as_ref().alpn_protocols);
        let dial = plan.dial.as_ref().map(|dial| &dial.tls.alpn_protocols);
        if serve.into_iter().chain(dial).any(Vec::is_empty) {
            return Err(Start::Alpn);
        }
        let dials = dials::Dials::new(plan.dial).map_err(Start::Tls)?;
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
            door = Some(door::Door::new(tls, &mut names).map_err(Start::Crypto)?);
        }
        Ok(Self {
            door,
            dials,
            all: shared::Shared {
                names,
                pages: Pages::default(),
                seal: Seal::new().map_err(Start::Crypto)?,
                store: Store::new(plan.memory / 2, 2 * usize::from(A::MTU)),
                hands: Purse::new(plan.memory / 2),
                knocks: Line::default(),
                links: Links::NEW,
                resets: 0,
            },
            window: vec![0; A::TX].into_boxed_slice(),
            now: timer::Tick::now(),
            cut: false,
        })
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
        self.land(host, wire.pass.now);
        let own = self;
        let rows = rows::Rows {
            own,
            work,
            host,
            wire,
        };
        turn::Turn { rows }.packet(packet.from, packet.bytes());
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
