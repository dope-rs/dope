use crate::{
    conn::seat::{self, pick},
    io, keep,
};
use dope::timer;

/// what the last turn left over
pub(crate) struct Left<L> {
    pub(crate) came: pick::Came,
    /// output written while an earlier send is under way
    pub(crate) behind: Vec<u8>,
    pub(crate) tx: pick::Tx<L>,
}

/// its memory with nothing in it, so that the next row never sees what lay there
pub(crate) struct Blank<L>(Box<Left<L>>);

impl<L> Blank<L> {
    pub(crate) fn begin(self) -> Box<Left<L>> {
        self.0
    }
}

impl<L> Default for Left<L> {
    fn default() -> Self {
        Self {
            came: pick::Came::default(),
            behind: Vec::new(),
            tx: pick::Tx::None,
        }
    }
}

impl<L> Left<L> {
    /// whether nothing is there but unread input
    fn is_bare(&self) -> bool {
        matches!(self.tx, pick::Tx::None) && self.behind.is_empty()
    }

    pub(crate) fn blank(self: Box<Self>) -> Result<Blank<L>, Box<Self>> {
        if self.is_bare() && self.came.rest.as_ref().is_empty() {
            Ok(Blank(self))
        } else {
            Err(self)
        }
    }
}

/// what a message keeps between turns
pub struct Busy<L> {
    /// `Some` only while something is left
    pub(crate) left: Option<Box<Left<L>>>,
    pub(crate) step: io::Step,
    /// input is only kept until the message continues
    pub(crate) wait: bool,
    /// the connection is gone, and the message continues without it
    pub(crate) lost: bool,
    /// the step to take once the last answer is out
    pub(crate) gone: Option<io::Step>,
}

impl<L> Default for Busy<L> {
    fn default() -> Self {
        Self {
            left: None,
            step: io::Step::Rest,
            wait: false,
            lost: false,
            gone: None,
        }
    }
}

impl<L> Busy<L> {
    pub(crate) const fn is_still(&self) -> bool {
        self.left.is_none() && self.gone.is_none()
    }

    /// whether the message only waits for more input
    pub(crate) fn is_bare(&self) -> bool {
        self.gone.is_none() && !self.wait && self.left.as_ref().is_none_or(|left| left.is_bare())
    }

    /// unread input bytes
    pub(crate) fn kept(&self) -> usize {
        self.left
            .as_ref()
            .map_or(0, |left| left.came.rest.as_ref().len())
    }

    pub(crate) fn is_out(&self) -> bool {
        self.left.as_ref().is_some_and(|left| left.tx.is_out())
    }

    pub(crate) fn answer(&mut self) -> Option<&mut io::Step> {
        match &mut self.gone {
            Some(step) => Some(step),
            None => self.left.as_mut()?.tx.answer(),
        }
    }
}

impl<L> seat::Guest<Busy<L>> {
    /// records how a turn ended; returns the due for more input
    #[inline(always)]
    pub(crate) fn goes<'d, A: io::Pace, P: io::Protocol<'d, Load = L>>(
        &mut self,
        keep::Said { pause, moved }: keep::Said,
        protocol: &P,
        now: timer::Tick,
    ) -> timer::Due {
        self.own.step = pause.step;
        self.own.wait = pause.step == io::Step::Wait && !protocol.is_duplex();
        self.until = pause.due;
        self.message.turned::<A>(now, pause.step, moved);
        self.message.read
    }
}
