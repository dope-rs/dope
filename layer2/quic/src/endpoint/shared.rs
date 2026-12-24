use crate::{
    endpoint::{names, net, store},
    packet,
};

/// what all connections of an endpoint share
pub(super) struct Shared<'d> {
    pub(super) names: names::Names,
    pub(super) seal: packet::Seal,
    pub(super) store: store::Store,
    pub(super) hands: store::Purse,
    pub(super) pages: store::Pages<'d>,
    pub(super) knocks: store::Line<2>,
    pub(super) links: store::Links,
    pub(super) resets: u32,
}

impl Shared<'_> {
    pub(super) const fn has_room(&self) -> bool {
        use crate::tls::Hand;
        self.hands.room() >= Hand::COST
    }

    pub(super) fn hand(&mut self, crypto: &mut net::Crypto) {
        let held = crypto.hand.as_ref().map_or(0, |hand| hand.held());
        self.hands.settle(crypto.held, held);
        crypto.held = held;
    }
}
