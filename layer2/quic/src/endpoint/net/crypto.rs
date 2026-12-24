use crate::{codec, path, tls};

/// the handshake until it is confirmed, and the memory charged for it
#[derive(Default)]
pub(in crate::endpoint) struct Crypto {
    pub(in crate::endpoint) hand: Option<Box<tls::Hand>>,
    pub(in crate::endpoint) held: usize,
    pub(super) sure: bool,
}

impl Crypto {
    pub(in crate::endpoint) fn is_waiting(&self) -> bool {
        self.hand.as_ref().is_some_and(|hand| hand.is_waiting())
    }

    pub(in crate::endpoint) fn confirm(
        &mut self,
        pace: &mut path::Pace,
    ) -> Result<(), codec::Code> {
        let hand = self.hand.as_mut().ok_or(codec::Code::Protocol)?;
        hand.spaces.confirm(pace);
        self.sure = true;
        Ok(())
    }

    pub(in crate::endpoint) fn due(&self, pace: &path::Pace) -> Option<u64> {
        self.hand.as_ref()?.spaces.due(pace)
    }
}
