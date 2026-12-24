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
pub(super) enum Next<B> {
    On(io::Said<B>),
    /// over, and so is the turn
    Over(keep::Went<B>),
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
        growth: &mut u64,
    ) {
        if self.kept {
            work.settle(host, growth);
        }
    }

    #[inline(always)]
    pub(super) fn turn<'d, P, I>(
        &mut self,
        work: &mut P::Work,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        io: &mut I,
    ) -> Result<Next<I::Brand>, P::Error>
    where
        P: io::Protocol<'d>,
        I: io::Io<'d, Peer = (), Load = P::Load>,
    {
        use crate::{
            io::{Step, Turn},
            keep::{Kept, Work},
        };
        let from = io.taken();
        let turn = Turn {
            hold,
            work: Work::of(&mut *work, &mut self.kept),
            host: &mut *host,
            io: &mut *io,
        };
        let said = inner.turn(turn)?.open();
        if said.step() != Step::Rest {
            self.blank = false;
            return Ok(Next::On(said));
        }
        let (is_last, taken) = (io.input().is_empty(), io.taken());
        if !is_last && self.blank && taken == from {
            return Ok(Next::On(said.with(Step::Read)));
        }
        if self.kept {
            work.quit(host);
        }
        if is_last {
            return Ok(Next::Over(keep::Went::Over(said.due())));
        }
        if taken != from
            && let Err(stall) = io.spend()
        {
            let again = said.with(Step::Again(stall.why()));
            return Ok(Next::Over(keep::Went::On(again)));
        }
        Ok(Next::New)
    }

    /// runs new messages back to back; returns the progress of the last
    #[inline(always)]
    pub(crate) fn begin<'d, P, I>(
        work: &mut P::Work,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        io: &mut I,
    ) -> (Result<keep::Went<I::Brand>, P::Error>, Self)
    where
        P: io::Protocol<'d>,
        I: io::Io<'d, Peer = (), Load = P::Load>,
    {
        loop {
            let mut far = Self::NEW;
            let went = match far.turn(work, inner, (&mut *hold, &mut *host), io) {
                Ok(Next::New) => continue,
                Ok(Next::Over(went)) => return (Ok(went), Self::NEW),
                Ok(Next::On(said)) => Ok(keep::Went::On(said)),
                Err(error) => Err(error),
            };
            return (went, far);
        }
    }
}
