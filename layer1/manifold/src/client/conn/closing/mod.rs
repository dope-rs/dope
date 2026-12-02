use std::{cell::Cell, mem};

use crate::client::{
    close,
    conn::{self, ClosePhase, CloseStatus, claim},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Packed {
    pub(in crate::client) phase: ClosePhase,
    pub(in crate::client) rule: close::Directive,
    pub(in crate::client) transport: claim::Transport,
    deferred: bool,
}

impl Packed {
    const fn new(phase: ClosePhase, rule: close::Directive) -> Self {
        Self {
            phase,
            rule,
            transport: claim::Transport::Preserved,
            deferred: false,
        }
    }

    const fn with(self, rule: close::Directive) -> Self {
        Self { rule, ..self }
    }

    const fn with_phase(self, phase: ClosePhase) -> Self {
        Self { phase, ..self }
    }

    pub(in crate::client) const fn effective(&self) -> close::Directive {
        self.rule
    }

    fn merged(self, rule: close::Directive) -> Self {
        self.with(self.effective().merge(rule))
    }

    pub(in crate::client) fn apply(&mut self, rule: close::Directive) -> &mut Self {
        *self = match self.phase {
            ClosePhase::Withdrawing => self.with(rule).with_phase(ClosePhase::Requested),
            ClosePhase::Requested
            | ClosePhase::Quarantining
            | ClosePhase::Retiring
            | ClosePhase::Draining
            | ClosePhase::Settled
            | ClosePhase::Finalized => self.merged(rule),
            ClosePhase::Claimed => {
                let mut next = self.merged(rule);
                next.deferred = true;
                next
            }
        };
        self
    }

    pub(in crate::client) fn claim(&mut self) {
        self.phase = ClosePhase::Claimed;
        self.deferred = false;
    }

    pub(in crate::client) fn restore(&mut self) -> bool {
        let pending = mem::take(&mut self.deferred);
        self.phase = if pending {
            ClosePhase::Settled
        } else {
            ClosePhase::Finalized
        };
        pending
    }

    pub(in crate::client) fn take_urgency(&mut self) -> claim::Urgency {
        if matches!(self.transport, claim::Transport::Discarded) {
            return claim::Urgency::Deferred;
        }
        match self.rule.policy() {
            close::Policy::Reconnect | close::Policy::Permanent => claim::Urgency::Deferred,
            close::Policy::ImmediateReconnect | close::Policy::ImmediatePermanent => {
                self.rule = self.rule.resume();
                self.transport = claim::Transport::Discarded;
                self.deferred |= matches!(self.phase, ClosePhase::Claimed);
                claim::Urgency::Immediate
            }
        }
    }

    pub(in crate::client) fn finalize(&mut self) -> claim::Urgency {
        let urgency = match self.rule.policy() {
            close::Policy::ImmediateReconnect | close::Policy::ImmediatePermanent => {
                match self.phase {
                    ClosePhase::Withdrawing
                    | ClosePhase::Requested
                    | ClosePhase::Quarantining
                    | ClosePhase::Retiring
                    | ClosePhase::Draining
                    | ClosePhase::Settled => {
                        self.rule = self.rule.resume();
                        self.transport = claim::Transport::Discarded;
                        claim::Urgency::Immediate
                    }
                    ClosePhase::Finalized | ClosePhase::Claimed => claim::Urgency::Deferred,
                }
            }
            close::Policy::Reconnect | close::Policy::Permanent => claim::Urgency::Deferred,
        };
        self.claim();
        urgency
    }

    pub(in crate::client) fn complete(
        &mut self,
        rule: close::Directive,
    ) -> (claim::Urgency, claim::Urgency) {
        self.apply(rule);
        self.phase = ClosePhase::Settled;
        let before = self.take_urgency();
        (before, self.finalize())
    }

    pub(in crate::client) const fn preserved(&self) -> bool {
        matches!(self.transport, claim::Transport::Preserved)
    }

    pub(in crate::client) const fn status(self) -> CloseStatus {
        CloseStatus::Closing(self.phase, self.effective())
    }
}

pub struct Closing {
    pub(in crate::client) state: Cell<Option<Packed>>,
    pub(in crate::client) transmit: Option<conn::Transmit>,
    pub(in crate::client) transmit_pending: bool,
}

impl Closing {
    pub(in crate::client) const fn new() -> Self {
        Self {
            state: Cell::new(None),
            transmit: None,
            transmit_pending: false,
        }
    }

    pub(in crate::client) fn record(
        transmit: &mut Option<conn::Transmit>,
        pending: &mut bool,
        failure: conn::Transmit,
    ) {
        if transmit.is_none() {
            *transmit = Some(failure);
            *pending = true;
        }
    }

    pub(in crate::client) fn withdraw(&mut self) -> bool {
        if self.state.get().is_some() {
            return false;
        }
        *self.state.get_mut() = Some(Packed::new(
            ClosePhase::Withdrawing,
            close::Directive::reconnect(close::Reason::EndpointRetired),
        ));
        true
    }

    pub(in crate::client) fn is_withdrawing(&self) -> bool {
        matches!(
            self.state.get(),
            Some(Packed {
                phase: ClosePhase::Withdrawing,
                ..
            })
        )
    }

    pub(in crate::client) fn apply(
        slot: &mut Option<Packed>,
        rule: close::Directive,
    ) -> &mut Packed {
        match slot {
            Some(state) => state.apply(rule),
            slot @ None => slot.insert(Packed::new(ClosePhase::Requested, rule)),
        }
    }

    pub(in crate::client) fn failed(&mut self, reason: close::Reason) -> &mut Packed {
        match self.state.get_mut() {
            slot @ None => slot.insert(Packed::new(
                ClosePhase::Requested,
                close::Directive::reconnect(reason),
            )),
            Some(state) => {
                match state.phase {
                    ClosePhase::Withdrawing => {
                        *state = state
                            .with(close::Directive::reconnect(reason))
                            .with_phase(ClosePhase::Requested);
                    }
                    ClosePhase::Requested
                    | ClosePhase::Quarantining
                    | ClosePhase::Retiring
                    | ClosePhase::Draining
                    | ClosePhase::Settled
                    | ClosePhase::Finalized => {
                        *state = state.with(close::Directive::with_policy(
                            reason,
                            state.effective().policy(),
                        ));
                    }
                    ClosePhase::Claimed => {
                        state.rule = close::Directive::with_policy(reason, state.rule.policy());
                        state.deferred = true;
                    }
                }
                state
            }
        }
    }

    pub(in crate::client) fn take_urgency(&mut self) -> claim::Urgency {
        self.state
            .get_mut()
            .as_mut()
            .map_or(claim::Urgency::Deferred, Packed::take_urgency)
    }

    pub(in crate::client) fn reason(&self) -> Option<close::Reason> {
        self.state.get().map(|state| state.effective().reason())
    }
}

impl close::Request for Closing {
    fn request(&self, rule: close::Directive) {
        let mut state = self.state.get();
        match &mut state {
            Some(state) => {
                state.apply(rule);
            }
            None => state = Some(Packed::new(ClosePhase::Requested, rule)),
        }
        self.state.set(state);
    }

    fn status(&self) -> CloseStatus {
        match self.state.get() {
            Some(state) => state.status(),
            None => CloseStatus::Open,
        }
    }
}

impl close::Request for Cell<Packed> {
    fn request(&self, rule: close::Directive) {
        let mut state = self.get();
        state.apply(rule);
        self.set(state);
    }

    fn status(&self) -> CloseStatus {
        self.get().status()
    }
}

const _: () = {
    let fields = mem::size_of::<Cell<Option<Packed>>>()
        + mem::size_of::<Option<conn::Transmit>>()
        + mem::size_of::<bool>();
    let align = mem::align_of::<Closing>();
    assert!(mem::size_of::<Closing>() == fields.div_ceil(align) * align);
};
