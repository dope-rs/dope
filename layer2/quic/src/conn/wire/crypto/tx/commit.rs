use crate::conn;
use crate::conn::wire::crypto::tx::{Crypto, stores};
use std::num::NonZero;

pub(in crate::conn) struct Commit(pub(in crate::conn::wire::crypto::tx) State);

pub(in crate::conn::wire::crypto::tx) enum State {
    Fresh {
        epoch: conn::Epoch,
        record: Crypto,
    },
    Ready {
        record: Crypto,
        key: stores::Key,
        rest: Option<Crypto>,
    },
    Probe {
        record: Crypto,
        key: stores::Key,
        carriers: NonZero<u16>,
    },
}

impl Commit {
    pub(in crate::conn) const fn record(&self) -> Crypto {
        match &self.0 {
            State::Fresh { record, .. }
            | State::Ready { record, .. }
            | State::Probe { record, .. } => *record,
        }
    }
}
