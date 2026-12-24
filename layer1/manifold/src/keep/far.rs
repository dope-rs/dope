use crate::{io, keep};

/// the progress of a message
#[derive(Clone, Copy)]
pub struct Far {
    /// it has not begun
    pub(crate) blank: bool,
    /// its work is in use and must be reset
    kept: bool,
}

/// the message after a turn
pub(super) enum Next {
    On(io::Pause),
    /// over, and so is the turn
    Over(keep::Went),
    /// over, and more input is there
    New,
}

impl Default for Far {
    fn default() -> Self {
        Self::NEW
    }
}

impl Far {
    pub(super) const NEW: Self = Self {
        blank: true,
        kept: false,
    };

    /// marks the work as kept until the message is over
    pub const fn work<'t, W>(&mut self, work: &'t mut W) -> &'t mut W {
        *self = Self {
            blank: false,
            kept: true,
        };
        work
    }

    /// ends the message and resets what it kept
    pub(crate) fn over<'d, H, W: keep::Keep<'d, H>>(self, work: &mut W, host: &mut H) {
        if self.kept {
            work.quit(host);
        }
    }

    pub(crate) fn settle<'d, H, W: keep::Keep<'d, H>>(
        self,
        work: &mut W,
        host: &mut H,
        seen: &io::Seen<'_, 'd>,
    ) {
        if self.kept {
            work.settle(host, seen);
        }
    }

    #[inline(always)]
    pub(super) fn turn<'w, 'd, P, O>(
        &mut self,
        work: &mut P::Work,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        io: &mut io::Io<'w, 'd, O>,
    ) -> Result<Next, P::Error>
    where
        P: io::Protocol<'d>,
        O: io::Out<'w, P::Load>,
    {
        use crate::{
            io::{Step, Turn},
            keep::{Kept, Work},
        };
        let from = io.input.at();
        let turn = Turn {
            hold,
            work: Work::of(&mut *work, &mut self.kept),
            host: &mut *host,
            io: &mut *io,
        };
        let pause = inner.turn(turn)?;
        if pause.step != Step::Rest {
            self.blank = false;
            return Ok(Next::On(pause));
        }
        let (is_last, at) = (io.input.is_empty(), io.input.at());
        if !is_last && self.blank && at == from {
            return Ok(Next::On(Step::Read.by(pause.due)));
        }
        if self.kept {
            work.quit(host);
        }
        if is_last {
            return Ok(Next::Over(keep::Went::Over(pause.due)));
        }
        if at != from && io.units.spend().is_err() {
            let again = Step::Spent.by(pause.due);
            return Ok(Next::Over(keep::Went::On(again)));
        }
        Ok(Next::New)
    }

    /// runs new messages back to back; returns the progress of the last
    #[inline(always)]
    pub(crate) fn begin<'w, 'd, P, O>(
        work: &mut P::Work,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        io: &mut io::Io<'w, 'd, O>,
    ) -> (Result<keep::Went, P::Error>, Self)
    where
        P: io::Protocol<'d>,
        O: io::Out<'w, P::Load>,
    {
        loop {
            let mut far = Self::NEW;
            let went = match far.turn(work, inner, (&mut *hold, &mut *host), io) {
                Ok(Next::New) => continue,
                Ok(Next::Over(went)) => return (Ok(went), Self::NEW),
                Ok(Next::On(pause)) => Ok(keep::Went::On(pause)),
                Err(error) => Err(error),
            };
            return (went, far);
        }
    }
}
