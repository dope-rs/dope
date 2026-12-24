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
    pub(crate) fn go<'w, 'd, P, O>(
        &mut self,
        work: &mut P::Work,
        inner: &mut P,
        (hold, host): (&mut P::Hold, &mut P::Host),
        io: &mut io::Io<'w, 'd, O>,
    ) -> Result<keep::Went, P::Error>
    where
        P: io::Protocol<'d>,
        O: io::Out<'w, P::Load>,
    {
        loop {
            use crate::keep::far::Next;
            let site = (&mut *hold, &mut *host);
            let next = self.far.turn(work, inner, site, io)?;
            if let Next::On(pause) = next {
                return Ok(keep::Went::On(pause));
            }
            *self = Self::from(keep::Far::NEW);
            if let Next::Over(went) = next {
                return Ok(went);
            }
        }
    }

    /// runs all messages in the input
    #[inline(always)]
    pub fn run<'w, 'd, P, O>(
        &mut self,
        work: &mut P::Work,
        inner: &mut P,
        site: (&mut P::Hold, &mut P::Host),
        io: &mut io::Io<'w, 'd, O>,
    ) -> Result<keep::Said, P::Error>
    where
        P: io::Protocol<'d>,
        O: io::Out<'w, P::Load>,
    {
        let start = io.input.at();
        let went = self.go(work, inner, site, io)?;
        Ok(went.told(inner, io.input.at() != start))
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
