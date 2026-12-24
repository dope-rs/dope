use crate::desk;
use dope::timer;

/// the pause and the health of a peer
pub(crate) struct Delay {
    pub(crate) is_down: bool,
    pub(crate) told: Option<timer::Tick>,
    pub(crate) outage: Option<desk::Outage>,
    pub(crate) until: timer::Due,
    pub(crate) proof: Option<timer::Tick>,
}

impl Delay {
    pub(crate) const CLEAR: Self = Self {
        is_down: false,
        told: None,
        outage: None,
        until: timer::Due::PAST,
        proof: None,
    };

    pub(crate) fn heal(&mut self, law: desk::Retry, now: timer::Tick) {
        if self.outage.is_some() && self.proof.is_some_and(|begun| law.is_healed(begun, now)) {
            self.outage = None;
            self.until = timer::Due::PAST;
        }
    }

    pub(crate) fn pause<U: desk::Pool>(&mut self, begun: timer::Tick) {
        if let Some(outage) = &self.outage {
            let until = outage.next(U::RETRY, begun);
            if !U::WHOLE || until > self.until {
                self.until = until;
            }
        }
    }
}
