use crate::conn::output::control::{self, kind, owner};
use crate::{errors::Code, wire::varint::VarInt};

const DEFERRED: u64 = 1 << 62;
const LIVE: u64 = 1 << 63;
const STATE: u64 = DEFERRED | LIVE;

#[repr(transparent)]
pub(in crate::conn) struct Signal(u64);

impl Signal {
    pub(in crate::conn) const fn new() -> Self {
        Self(0)
    }

    pub(in crate::conn) const fn is_deferred(&self) -> bool {
        self.0 & STATE == DEFERRED
    }

    pub(in crate::conn) const fn is_empty(&self) -> bool {
        self.0 == 0
    }

    pub(in crate::conn) fn deferred(&mut self) -> Option<owner::Deferred<'_>> {
        if !self.is_deferred() {
            return None;
        }
        let value = self.0 & Code::MAX_VALUE;
        Some(owner::Deferred {
            signal: self,
            code: Code::from_varint(VarInt::saturate(value as u128)),
        })
    }

    pub(in crate::conn) fn defer(&mut self, pending: &mut control::State, value: Code) {
        pending.storage.remove(&mut self.owner());
        self.0 = DEFERRED | value.get();
    }

    pub(in crate::conn::output::control) fn owner(&self) -> Option<owner::Key<kind::StopSending>> {
        if self.0 & LIVE == 0 {
            None
        } else {
            owner::Key::from_raw(self.0 & !LIVE)
        }
    }

    pub(in crate::conn::output::control::owner) fn set_owner(
        &mut self,
        owner: owner::Key<kind::StopSending>,
    ) {
        self.0 = LIVE | owner.into_raw();
    }

    pub(in crate::conn::output::control) fn clear(&mut self) {
        self.0 = 0;
    }
}
