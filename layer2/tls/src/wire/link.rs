use crate::{side, wire::error};
use dope_manifold::{
    io::{
        self,
        layer::{self, Records as _},
    },
    keep,
};

pub(crate) struct Link<'d, S: crate::Side<'d>> {
    layer: side::Records<'d, S>,
    /// received text, at the front of the window
    text: io::Joined,
    /// while a message is unfinished: input length at the last look
    flows: Option<usize>,
    is_over: bool,
    is_fin: bool,
    pub(super) has_moved: bool,
    last: Last,
}

enum Last {
    None,
    Fin,
    Close(io::Cause<()>),
    Fault(Box<rustls::Error>),
}

enum Past {
    Said,
    Again(io::Step),
    Over(io::Cause<()>),
}

impl<'d, S: crate::Side<'d>> Link<'d, S> {
    pub(crate) fn new(conn: S::Conn) -> Result<Self, rustls::Error> {
        use dope_manifold::io::layer::Maker as _;
        Ok(Self {
            layer: S::Maker::make(conn)?,
            text: io::Joined::default(),
            flows: None,
            is_over: false,
            is_fin: false,
            has_moved: false,
            last: Last::None,
        })
    }

    pub(crate) fn late(&mut self) {
        self.last = Last::Close(io::Cause::Late);
    }

    pub(crate) fn above<E>(&self, cause: io::Cause<error::Error<E, S::Cause>>) -> io::Cause<E> {
        match (&self.last, cause) {
            (Last::Close(told), io::Cause::Done) => told.below(),
            (Last::Fault(_), io::Cause::Done) => io::Cause::Layer,
            (_, cause) => error::Error::above(cause),
        }
    }

    /// records the cause and builds the error
    #[cold]
    fn broken<E>(&mut self, cause: rustls::Error) -> error::Error<E, S::Cause> {
        let (told, kept) = S::part(cause);
        if let Some(cause) = kept {
            self.last = Last::Fault(cause.into());
        }
        error::Error::Tls(told)
    }

    pub(crate) const fn fault(&self) -> Option<&rustls::Error> {
        match &self.last {
            Last::Fault(error) => Some(error),
            _ => None,
        }
    }

    #[cold]
    fn end<'w, L, O>(&mut self, wire: &mut io::Io<'w, 'd, O>, told: io::Cause<()>) -> io::Pause
    where
        O: io::Out<'w, L>,
    {
        self.last = Last::Close(told);
        if !self.is_fin
            && let Err(step) = self.layer.close(wire)
        {
            return step.into();
        }
        io::Step::Close.into()
    }

    #[cold]
    fn fin<'w, L, O>(&mut self, wire: &mut io::Io<'w, 'd, O>) -> Result<(), io::Step>
    where
        O: io::Out<'w, L>,
    {
        self.last = Last::Fin;
        self.layer.close(wire)?;
        wire.out.fin();
        self.is_fin = true;
        self.last = Last::None;
        Ok(())
    }

    /// ends the connection, with the alert of its layer if there is one and room for it
    #[cold]
    fn fail<'w, L, O, E>(
        &mut self,
        cause: rustls::Error,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Result<io::Pause, error::Error<E, S::Cause>>
    where
        O: io::Out<'w, L>,
    {
        if !self.is_fin && matches!(self.layer.flush(wire), Ok(layer::Said::Words)) {
            self.last = Last::Fault(cause.into());
            let step = if S::SERVER {
                io::Step::Close
            } else {
                io::Step::Room
            };
            return Ok(step.into());
        }
        Err(self.broken(cause))
    }

    /// finishes what an earlier turn had no room for
    #[cold]
    fn past<'w, L, O>(&mut self, wire: &mut io::Io<'w, 'd, O>) -> Result<Past, rustls::Error>
    where
        O: io::Out<'w, L>,
    {
        match self.last {
            Last::Fault(ref mut cause) => {
                use std::mem::replace;
                Err(replace(&mut **cause, rustls::Error::HandshakeNotComplete))
            }
            Last::Close(told) => Ok(Past::Over(told)),
            Last::Fin | Last::None => Ok(match self.fin(wire) {
                Ok(()) => Past::Said,
                Err(step) => Past::Again(step),
            }),
        }
    }

    #[inline(never)]
    pub(crate) fn turn<'w, P, O>(
        &mut self,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        mut work: keep::Work<'_, P::Work>,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Result<io::Pause, error::Error<P::Error, S::Cause>>
    where
        P: layer::Secure<'d, S>,
        O: io::Out<'w, P::Load>,
    {
        if !matches!(self.last, Last::None) {
            match self.past(wire) {
                Ok(Past::Said) => {}
                Ok(Past::Again(step)) => return Ok(step.into()),
                Ok(Past::Over(told)) => return Ok(self.end(wire, told)),
                Err(cause) => return Err(self.broken(cause)),
            }
        }
        use dope_manifold::io::layer::Records;
        let mut page = <side::Records<'d, S> as Records>::Page::default();
        let mut dry = false;
        let left = self.flows;
        let mut moved = left.is_some_and(|left| wire.input.bytes().len() > left);
        loop {
            use crate::wire::record::MARGIN;
            use dope_manifold::io::layer::Went;
            let mut full = false;
            while !dry && !full && !self.is_over && self.text.len() < P::PIECE {
                use dope_manifold::io::layer::Look;
                match self.layer.next(wire, &mut self.text, &mut page) {
                    Ok(Look::None) => {
                        dry = true;
                        break;
                    }
                    Ok(Look::Last) => dry = true,
                    Ok(Look::More) => {}
                    Ok(Look::Over) => self.is_over = true,
                    Err(cause) => return self.fail(cause, wire),
                }
                full = wire.units.spend().is_err();
            }
            let mut is_owed = false;
            if !self.is_fin {
                match self.layer.flush(wire) {
                    Ok(said) => is_owed = said == layer::Said::Owed,
                    Err(cause) => return Err(self.broken(cause)),
                }
            }
            let seen = self.text.len().min(P::PIECE);
            let is_last = self.is_over && seen == self.text.len();
            let (io::Pause { step, due }, went, end) = {
                use dope_manifold::io::{Seen, Turn, layer::Way as _};
                let Some(input) = wire.input.front(seen) else {
                    use dope_sys::kernel::raw::Native;
                    Native::invalid(format_args!("opened bytes"))
                };
                let mut open = io::Io {
                    seen: Seen {
                        ended: is_last,
                        ..wire.seen
                    },
                    units: &mut *wire.units,
                    input,
                    out: self.layer.go(&wire.seen, &mut wire.out, &mut page),
                };
                let turn = Turn {
                    hold,
                    work: work.lend(),
                    host,
                    io: &mut open,
                };
                let pause = inner.turn(turn).map_err(error::Error::Protocol)?;
                let io::Io { input, out, .. } = open;
                (pause, out.end(), input.at())
            };
            let Went { wrote, fin } = match went {
                Ok(went) => went,
                Err(cause) => return self.fail(cause, wire),
            };
            let took = (end - wire.input.at()) as usize;
            let hidden = self.text.len() > seen;
            self.text.leave(&mut wire.input, took);
            moved |= inner.has_moved(took != 0);
            let is_blank = self.text.is_empty();
            match step {
                io::Step::Close => return Ok(self.end(wire, io::Cause::Done)),
                io::Step::Rest if is_blank && self.is_over => {
                    return Ok(self.end(wire, io::Cause::Done));
                }
                io::Step::Rest => self.flows = None,
                _ if seen == 0 => {}
                _ => self.flows = is_blank.then(|| self.flows.unwrap_or_default()),
            }
            if fin
                && !self.is_fin
                && let Err(step) = self.fin(wire)
            {
                return Ok(step.into());
            }
            let pause = match step {
                io::Step::Rest if !is_owed => step.by(due),
                io::Step::Read if self.is_over && !hidden => {
                    return Ok(self.end(wire, io::Cause::Peer));
                }
                io::Step::Read if took != 0 && !full && (hidden || !dry && !self.is_over) => {
                    continue;
                }
                io::Step::Read if took == 0 && seen == P::PIECE => io::Step::Room.into(),
                io::Step::Room if wrote && wire.out.space().spare() > MARGIN => continue,
                io::Step::Room if wire.out.widen(&wire.seen).is_ok() => continue,
                _ => {
                    if let Some(left) = &mut self.flows {
                        *left = wire.input.bytes().len();
                    }
                    let step = match step {
                        io::Step::Read if full => io::Step::Spent,
                        io::Step::Room | io::Step::Stuck | io::Step::Spent if full && !dry => {
                            io::Step::Spent
                        }
                        io::Step::Room | io::Step::Stuck | io::Step::Spent => step,
                        _ if is_owed && full => io::Step::Spent,
                        _ if is_owed => io::Step::Room,
                        _ => step,
                    };
                    step.by(due)
                }
            };
            self.has_moved |= moved;
            return Ok(pause);
        }
    }
}
