use crate::{io, keep};
use dope::timer;
use std::ops;

/// the progress of a message, and when its next input is due
pub struct Message {
    pub(crate) read: timer::Due,
    pub(crate) far: keep::Far,
}

impl Default for Message {
    fn default() -> Self {
        Self::from(keep::Far::NEW)
    }
}

impl From<keep::Far> for Message {
    fn from(far: keep::Far) -> Self {
        Self {
            read: timer::Due::NONE,
            far,
        }
    }
}

impl Message {
    /// continues the message, then runs the ones behind it
    #[inline(always)]
    pub(crate) fn go<'d, P, I>(
        &mut self,
        work: &mut P::Work,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        io: &mut I,
    ) -> Result<keep::Went<I::Brand>, P::Error>
    where
        P: io::Protocol<'d>,
        I: io::Io<'d, Peer = (), Load = P::Load>,
    {
        loop {
            use crate::keep::far::Next;
            let site = (&mut *hold, &mut *host);
            let next = self.far.turn(work, inner, site, io)?;
            if let Next::On(said) = next {
                return Ok(keep::Went::On(said));
            }
            *self = Self::from(keep::Far::NEW);
            if let Next::Over(went) = next {
                return Ok(went);
            }
        }
    }

    /// runs all messages in the input
    #[inline(always)]
    pub fn run<'d, P, I>(
        &mut self,
        work: &mut P::Work,
        inner: &mut P,
        site: (&mut P::Hold, &mut P::Host),
        io: &mut I,
    ) -> Result<io::Said<I::Brand>, P::Error>
    where
        P: io::Protocol<'d>,
        I: io::Io<'d, Peer = (), Load = P::Load>,
    {
        let start = io.taken();
        let went = self.go(work, inner, site, io)?;
        Ok(went.told(inner, io.taken() != start))
    }

    pub(crate) fn turned<A: io::Pace>(
        &mut self,
        now: timer::Tick,
        step: crate::io::Step,
        moved: bool,
    ) {
        if step != crate::io::Step::Read {
            self.read = timer::Due::NONE;
        } else if moved || self.read.is_none() {
            use crate::keep::after;
            self.read = after(now, A::READ);
        }
    }

    pub fn late<'d, P: io::Protocol<'d>>(
        &mut self,
        work: &mut P::Work,
        inner: &mut P,
    ) -> ops::ControlFlow<()> {
        self.read = timer::Due::NONE;
        if self.far.blank {
            inner.late(None)
        } else {
            inner.late(Some(self.far.work(work)))
        }
    }

    pub fn lost<'d, P: io::Protocol<'d>>(
        &mut self,
        work: &mut P::Work,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
    ) -> ops::ControlFlow<()> {
        self.read = timer::Due::NONE;
        if self.far.blank {
            return ops::ControlFlow::Break(());
        }
        inner.lost(hold, self.far.work(work), host)
    }
}
