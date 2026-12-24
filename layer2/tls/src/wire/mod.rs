use crate::record;
use dope::timer;
use dope_manifold::{desk, io, keep};
use dope_sys::socket::addr;
use std::{mem, ops};

pub(crate) mod ask;
pub(crate) mod error;
pub(crate) mod fault;
mod hello;
mod link;
pub(crate) mod secure;

pub(crate) use hello::Hello;
pub(crate) use link::Link;

/// two full records: one in use, one in transit
const WINDOW: usize = 2 * (record::HEAD + record::PLAIN + record::TAG + 1);

const fn most(one: usize, two: usize) -> usize {
    if one > two { one } else { two }
}

/// the protocol `P` over TLS, or in the clear where `Secure::tls` is `None`
pub struct Wire<'d, S: crate::Side<'d>, P>(State<'d, S, P>);

/// origin of a connection before its handshake
#[derive(Clone, Copy)]
struct Guest {
    door: u8,
    peer: Option<addr::Internet>,
}

enum State<'d, S: crate::Side<'d>, P> {
    Plain(P),
    Idle(S, Guest),
    Asked(S, Guest, timer::Due),
    Hello(Box<Hello<'d, S>>, Guest),
    Open(Box<Link<'d, S>>, P),
    /// the handshake failed
    Broken(Box<rustls::Error>),
    Gone,
}

impl Guest {
    fn origin<'a>(self, alpn: Option<&'a [u8]>, leaf: Option<&'a [u8]>) -> io::Origin<'a> {
        let Self { door, peer } = self;
        io::Origin {
            door,
            peer,
            alpn,
            leaf,
        }
    }
}

impl<'d, S, P> io::Protocol<'d> for Wire<'d, S, P>
where
    S: crate::Side<'d>,
    P: crate::Secure<'d, S>,
{
    type Host = P::Host;
    type Hold = P::Hold;
    type Work = P::Work;
    type Load = P::Load;
    type Error = error::Error<P::Error, S::Cause>;

    const RX: usize = most(P::RX + record::MOST + io::Joined::GAP, WINDOW);
    const TX: usize = {
        use crate::record::{ALERT, RENEW, TAIL};
        let records = P::TX / record::PLAIN + 2;
        let over = ALERT + RENEW;
        most(P::TX + records * (record::HEAD + TAIL), WINDOW) + over
    };
    const DUPLEX: bool = P::DUPLEX;
    const FIRST: bool = P::FIRST || !S::SERVER;

    fn open(host: &mut P::Host, hold: &mut P::Hold, from: io::Origin<'_>) -> Self {
        Self(match P::tls(host, hold, from.door) {
            Some(side) => State::Idle(
                side,
                Guest {
                    door: from.door,
                    peer: from.peer,
                },
            ),
            None => State::Plain(P::open(host, hold, from)),
        })
    }

    #[inline]
    fn turn<I: io::Io<'d, Peer = (), Load = P::Load>>(
        &mut self,
        dope_manifold::io::Turn {
            hold,
            work,
            host,
            io,
        }: dope_manifold::io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error> {
        let site = (hold, host);
        match &mut self.0 {
            State::Plain(inner) => Self::plain(inner, site, work, io),
            State::Open(link, inner) => link.turn(inner, site, work, io),
            _ => self.begin(site, work, io),
        }
    }

    fn is_duplex(&self) -> bool {
        matches!(&self.0, State::Plain(inner) | State::Open(_, inner) if inner.is_duplex())
    }

    fn has_moved(&mut self, took: bool) -> bool {
        use std::mem::take;
        match &mut self.0 {
            State::Plain(inner) => inner.has_moved(took),
            State::Open(link, _) => take(&mut link.has_moved),
            _ => false,
        }
    }

    fn lost(
        &mut self,
        hold: &mut P::Hold,
        work: &mut P::Work,
        host: &mut P::Host,
    ) -> ops::ControlFlow<()> {
        let (State::Plain(inner) | State::Open(_, inner)) = &mut self.0 else {
            return ops::ControlFlow::Break(());
        };
        inner.lost(hold, work, host)?;
        self.0 = match mem::replace(&mut self.0, State::Gone) {
            State::Open(_, inner) => State::Plain(inner),
            state => state,
        };
        ops::ControlFlow::Continue(())
    }

    fn late(&mut self, work: Option<&mut P::Work>) -> ops::ControlFlow<()> {
        match &mut self.0 {
            State::Plain(inner) => inner.late(work),
            State::Open(_, inner) if work.is_some() => inner.late(work),
            State::Open(link, inner) => {
                if inner.late(None).is_break() {
                    link.late();
                }
                ops::ControlFlow::Continue(())
            }
            _ => ops::ControlFlow::Break(()),
        }
    }

    fn end(self, host: &mut P::Host, cause: io::Cause<Self::Error>) {
        let told = match &cause {
            io::Cause::Protocol(error::Error::Tls(cause)) => S::told(cause),
            _ => None,
        };
        let kept = match &self.0 {
            State::Hello(hello, _) => hello.fault(),
            State::Open(link, _) => link.fault(),
            State::Broken(cause) => Some(&**cause),
            _ => None,
        };
        if let Some(error) = told.or(kept) {
            P::broken(host, error.into());
        }
        match self.0 {
            State::Plain(inner) => inner.end(host, error::Error::above(cause)),
            State::Open(link, inner) => inner.end(host, link.above(cause)),
            _ => {}
        }
    }
}

impl<'d, S: crate::Side<'d>, P: crate::Secure<'d, S>> Wire<'d, S, P> {
    /// the handshake failed
    #[cold]
    fn broken(&mut self, cause: rustls::Error) -> error::Error<P::Error, S::Cause> {
        let (told, kept) = S::part(cause);
        self.0 = kept.map_or(State::Gone, |cause| State::Broken(cause.into()));
        error::Error::Tls(told)
    }

    /// a turn without TLS
    #[inline(never)]
    fn plain<I: io::Io<'d, Peer = (), Load = P::Load>>(
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        work: keep::Work<'_, P::Work>,
        io: I,
    ) -> Result<io::Answer<I>, error::Error<P::Error, S::Cause>> {
        let turn = dope_manifold::io::Turn {
            hold,
            work,
            host,
            io,
        };
        inner.turn(turn).map_err(error::Error::Protocol)
    }

    /// a turn of the handshake, then of the protocol once it is done
    #[cold]
    fn begin<I: io::Io<'d, Peer = (), Load = P::Load>>(
        &mut self,
        (hold, host): (&mut P::Hold, &mut P::Host),
        work: keep::Work<'_, P::Work>,
        io: I,
    ) -> Result<io::Answer<I>, error::Error<P::Error, S::Cause>> {
        let mut turn = dope_manifold::io::Turn {
            hold,
            work,
            host,
            io,
        };
        match self.greet(&mut turn) {
            Ok(None) => {
                use dope_manifold::io::Protocol as _;
                self.turn(turn)
            }
            Ok(Some(pause)) => Ok(pause.answer(turn.io)),
            Err(cause) => Err(self.broken(cause)),
        }
    }

    /// a turn of the handshake, `None` once it is done
    fn greet<I: io::Io<'d, Peer = (), Load = P::Load>>(
        &mut self,
        turn: &mut dope_manifold::io::Turn<'_, 'd, Self, I>,
    ) -> Result<Option<io::Pause>, rustls::Error> {
        use dope_manifold::io::Step;
        let wire = &mut turn.io;
        let now = wire.now();
        let mut early = None;
        match &self.0 {
            State::Idle(..) if S::SERVER && wire.input().is_empty() => {
                let is_ended = wire.is_ended();
                early = Some(if is_ended { Step::Read } else { Step::Rest });
            }
            State::Idle(side, _) => {
                if let Some(ask) = side.ask()
                    && let Err(stall) = wire.space().put(ask.words)
                {
                    early = Some(Step::Again(stall.why()));
                }
            }
            _ => {}
        }
        if let Some(step) = early {
            let due = timer::Due::NONE;
            return Ok(Some(io::Pause { step, due }));
        }
        let (mut hello, from) = match mem::replace(&mut self.0, State::Gone) {
            State::Hello(hello, from) => (hello, from),
            State::Idle(side, from) if side.ask().is_none() => {
                (Box::new(Hello::new(side, now)?), from)
            }
            State::Idle(side, from) => {
                let due = now.after(side.limit());
                self.0 = State::Asked(side, from, due);
                return self.greet(turn);
            }
            State::Asked(side, from, due) => {
                use rustls::InvalidMessage;
                let mut input = wire.input();
                let is_tls = match (input.bytes(), side.ask()) {
                    (&[], _) => {
                        self.0 = State::Asked(side, from, due);
                        let step = Step::Read;
                        return Ok(Some(io::Pause { step, due }));
                    }
                    (&[said], Some(ask)) if said == ask.yes => true,
                    (&[said], Some(ask)) if Some(said) == ask.no => false,
                    _ => return Err(InvalidMessage::InvalidContentType.into()),
                };
                input.take(1);
                if !is_tls {
                    let from = from.origin(None, None);
                    self.0 = State::Plain(P::open(turn.host, turn.hold, from));
                    return Ok(None);
                }
                (Box::new(Hello::new(side, now)?), from)
            }
            _ => {
                use dope_sys::kernel::raw::Native;
                Native::invalid(format_args!("handshake is over"))
            }
        };
        if let Some(step) = hello.turn(wire)? {
            let due = hello.due;
            self.0 = State::Hello(hello, from);
            return Ok(Some(io::Pause { step, due }));
        }
        let conn = hello.conn;
        let leaf = match conn.peer_certificates() {
            Some([leaf, ..]) if !S::SERVER => Some(leaf.as_ref()),
            _ => None,
        };
        let from = from.origin(conn.alpn_protocol(), leaf);
        let inner = P::open(turn.host, turn.hold, from);
        self.0 = match Link::new(conn) {
            Ok(link) => State::Open(Box::new(link), inner),
            Err(cause) => {
                inner.end(turn.host, io::Cause::Layer);
                return Err(cause);
            }
        };
        let is_first = P::FIRST || !turn.io.input().is_empty();
        Ok((!is_first).then_some(io::Pause {
            step: Step::Rest,
            due: timer::Due::NONE,
        }))
    }
}

impl<'d, U, P> desk::Carry<'d, U> for Wire<'d, crate::Client, P>
where
    U: desk::Pool,
    U::Fault: From<fault::Fault>,
    P: desk::Carry<'d, U> + crate::Secure<'d, crate::Client>,
{
    fn blame(cause: io::Cause<&Self::Error>) -> U::Fault {
        match cause {
            io::Cause::Protocol(error::Error::Tls(error)) => fault::Fault::from(&**error).into(),
            io::Cause::Protocol(error::Error::Protocol(error)) => {
                P::blame(io::Cause::Protocol(error))
            }
            other => P::blame(other.below()),
        }
    }
}
