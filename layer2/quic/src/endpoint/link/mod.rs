use crate::{
    app, codec,
    endpoint::{self, net, shared},
    tls,
};
use dope::{timer, wake};
use dope_manifold::{conn, post};
use std::ops;

mod fault;
mod frames;
mod gone;
pub(super) mod long;
mod piece;
pub(super) mod short;
mod spout;
mod top;
mod turn;
pub(super) mod visit;

/// a connection and its stage
pub struct Link<'d, A: app::App<'d>, const N: usize> {
    pub(super) stage: Stage<A>,
    pub(super) own: Own<'d, A::Path>,
    pub(super) table: endpoint::Table<N>,
}

/// state common to all stages
pub(super) struct Own<'d, P> {
    pub(super) hold: app::Hold,
    pub(super) net: net::Net<'d, P>,
    /// where it stands in the worker's purse
    pub(super) purse: conn::Ranks<'d>,
    pub(super) entry: Entry,
    stuck: u128,
    next: u32,
    late: bool,
    due: timer::Due,
}

pub(super) enum Stage<A> {
    Shakes(timer::Due),
    Open(Open<A>),
    Told(Told<A>),
    Over(timer::Due, Option<Box<A>>),
}

pub(super) struct Open<A> {
    pub(super) since: timer::Tick,
    app: A,
    keys: tls::Keys,
}

pub(super) struct Told<A> {
    pub(super) heard: u32,
    pub(super) until: timer::Due,
    left: Option<Box<A>>,
    keys: Option<tls::Keys>,
    app: bool,
    code: codec::Varint,
}

pub(super) struct Entry {
    pub(super) guest: Option<u32>,
    pub(super) first: Option<u64>,
}

pub(super) const GRACE: timer::Span = timer::Span::ms(1000);

/// what an eviction has to free
#[derive(Clone, Copy)]
pub(super) enum Lack {
    Row,
    Page,
}

/// result of a packet
pub(super) enum Verdict {
    Junk,
    Heard,
    Knock,
}

/// result of a frame; `Short` was dropped and will be resent
pub(super) enum Took {
    Whole,
    Short,
}

/// a connection at any stage, with its surroundings
pub(super) struct Hands<'a, 'd, A: app::App<'d>, I, const N: usize> {
    pub(super) link: &'a mut Link<'d, A, N>,
    pub(super) all: &'a mut shared::Shared<'d>,
    pub(super) host: &'a mut A::Host,
    pub(super) wire: &'a mut post::Wire<'d, I>,
}

/// an open connection without its streams, with its surroundings
pub(super) struct Core<'a, 'd, A: app::App<'d>, I> {
    pub(super) open: &'a mut Open<A>,
    pub(super) own: &'a mut Own<'d, A::Path>,
    pub(super) all: &'a mut shared::Shared<'d>,
    pub(super) host: &'a mut A::Host,
    pub(super) wire: &'a mut post::Wire<'d, I>,
}

/// an open connection with its streams, for one turn
pub(super) struct Seat<'a, 'd, A: app::App<'d>, I, const N: usize> {
    pub(super) core: Core<'a, 'd, A, I>,
    pub(super) table: &'a mut endpoint::Table<N>,
    pub(super) streams: &'a mut endpoint::Streams<'d, A, N>,
    /// overflow buffer shared by all connections
    pub(super) window: &'a mut [u8],
    pub(super) wake: wake::Wake<'d>,
}

impl<A> Stage<A> {
    pub(super) const fn is_over(&self) -> bool {
        matches!(self, Self::Told(..) | Self::Over(..))
    }

    pub(super) fn left(&mut self) -> Option<&mut A> {
        match self {
            Self::Told(Told { left, .. }) | Self::Over(_, left) => left.as_deref_mut(),
            Self::Shakes(_) | Self::Open(_) => None,
        }
    }

    fn done(&mut self) {
        if let Self::Told(Told { left, .. }) | Self::Over(_, left) = self {
            *left = None;
        }
    }
}

impl<'d, A: app::App<'d>, const N: usize> Link<'d, A, N> {
    pub(super) fn new(
        mut hold: app::Hold,
        net: net::Net<'d, A::Path>,
        limit: timer::Due,
        purse: conn::Ranks<'d>,
    ) -> Self {
        use crate::stream::Table;
        let [bi, uni] = app::Limits::of::<A>(hold.side).streams;
        hold.bi = bi.into();
        Self {
            stage: Stage::Shakes(limit),
            table: Table::new(hold.side, bi, uni),
            own: Own {
                stuck: 0,
                next: 0,
                late: false,
                due: timer::Due::NONE,
                entry: Entry {
                    guest: None,
                    first: None,
                },
                hold,
                net,
                purse,
            },
        }
    }

    /// it stands, and does not go for a newcomer
    pub(super) const fn is_held(&self) -> bool {
        A::HELD && matches!(self.stage, Stage::Open(_))
    }

    pub(super) fn is_spare(&self, what: Lack, now: timer::Tick) -> bool {
        use dope_manifold::io::Pace;
        let net = &self.own.net;
        match what {
            Lack::Row => {
                let silent = net.heard.after(<A::Pace as Pace>::READ);
                let rests = self.table.is_idle() && matches!(self.stage, Stage::Open(_));
                !self.is_held() && (rests || self.stage.is_over() || silent.is_past(now))
            }
            Lack::Page => {
                let is_late = |since: timer::Tick| since.after(GRACE).is_past(now);
                net.packets.held != 0 && net.unheard().is_some_and(is_late)
            }
        }
    }

    pub(super) fn silence(&self) -> timer::Due {
        use dope_manifold::io::Pace;
        let net = &self.own.net;
        if let Stage::Shakes(limit) = self.stage {
            return net.heard.after(<A::Pace as Pace>::READ).min(limit);
        }
        net.silence::<A::Pace>(app::Limits::of::<A>(self.own.hold.side).idle)
    }
}

impl<'d, A: app::App<'d>, I> Core<'_, 'd, A, I> {
    fn out(&mut self) -> net::Out<'_, 'd, A::Path, I> {
        net::Out {
            net: &mut self.own.net,
            keys: &mut self.open.keys,
            all: self.all,
            now: self.wire.pass.now,
            mail: &mut self.wire.out,
        }
    }
}

pub(super) fn end<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    Hands {
        link, host, wire, ..
    }: Hands<'_, 'd, A, I, N>,
    streams: &mut endpoint::Streams<'d, A, N>,
    how: crate::app::Closed<A::Error>,
) -> ops::ControlFlow<()> {
    use crate::endpoint::until;
    use dope_manifold::io::Cause;
    use std::mem::replace;
    let now = wire.pass.now;
    let own = &mut link.own;
    let mut is_left = false;
    let rests = matches!(link.stage, Stage::Open(_)) && link.table.is_idle();
    for at in streams.places() {
        if let Stage::Open(open) = &mut link.stage
            && let Some(mut place) = streams.at(at)
            && place
                .live
                .lost(&mut open.app, &mut own.hold, host)
                .is_continue()
        {
            is_left = true;
        } else {
            streams.close(at, host);
        }
    }
    own.stuck = 0;
    own.net.clear(&mut wire.out);
    let until = until(now.ns() + own.net.road.pace.trip.rest(), now);
    let (mut top, keys) = match replace(&mut link.stage, Stage::Over(until, None)) {
        Stage::Open(open) => (Some(open.app), Some(open.keys)),
        _ => (None, None),
    };
    let mut left = None;
    if is_left {
        left = top.take().map(Box::new);
    }
    let told = match &how {
        crate::app::Closed::App(error) => Ok((true, A::code(Cause::Protocol(error)))),
        crate::app::Closed::Local(code) => Ok((true, *code)),
        crate::app::Closed::Broken(error) => Ok((false, error.code().into())),
        // nothing of it is lost, and it may ask again on another connection
        crate::app::Closed::Spare if rests => Ok((true, A::code(Cause::Done))),
        crate::app::Closed::Late | crate::app::Closed::Spare => Err(timer::Due::NONE),
        crate::app::Closed::Peer { .. } | crate::app::Closed::Reset => Err(until),
    };
    link.stage = match told {
        Ok((app, code)) => Stage::Told(Told {
            left,
            keys,
            app,
            code,
            heard: 0,
            until,
        }),
        Err(until) => Stage::Over(until, left),
    };
    A::closed(top, host, &own.hold, how)
}
