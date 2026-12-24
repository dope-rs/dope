use crate::{
    conn::seat::{self, pick},
    io,
};
use dope::timer;

/// what the last turn left over
pub(crate) struct Left<L> {
    pub(crate) came: pick::Came,
    /// output written while an earlier send is under way
    pub(crate) behind: Vec<u8>,
    pub(crate) tx: pick::Tx<L>,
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
    fn is_empty(&self) -> bool {
        matches!(self.tx, pick::Tx::None)
            && self.came.rest.as_ref().is_empty()
            && self.behind.is_empty()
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

    pub(crate) fn left(&mut self) -> &mut Left<L> {
        self.left.get_or_insert_default()
    }

    pub(crate) fn clear(&mut self) {
        if self.left.as_ref().is_some_and(|left| left.is_empty()) {
            self.left = None;
        }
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
        said: &io::Said<io::Apart>,
        protocol: &P,
        now: timer::Tick,
    ) -> timer::Due {
        let step = said.step();
        self.own.step = step;
        self.own.wait = step == io::Step::Wait && !protocol.is_duplex();
        self.until = said.due();
        self.message.turned::<A>(now, step, said.is_moved());
        self.message.read
    }
}
