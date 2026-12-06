pub(in crate::conn) use crate::conn::wire::crypto::tx::stores::table::prepared::sealed::prepared::Prepared;
use crate::conn::{
    self,
    machine::storage::compact,
    wire::crypto::tx::{self, commit, stores},
};
use std::num::NonZero;
mod sealed;

/// The selected frame and the same delivery journal selected to transmit it.
pub(in crate::conn) struct Selection<'tx> {
    pub(in crate::conn::wire::crypto::tx) tx: &'tx mut tx::Tx,
    pub(in crate::conn::wire::crypto::tx) commit: commit::Commit,
}

enum Action {
    Ready {
        key: stores::Key,
        record: tx::Crypto,
    },
    Probe {
        key: stores::Key,
        carriers: NonZero<u16>,
    },
    Insert {
        selection: Insert,
        vacancy: compact::raw::Vacancy,
    },
}

enum Insert {
    Fresh {
        epoch: conn::Epoch,
        record: tx::Crypto,
    },
    Split {
        key: stores::Key,
        record: tx::Crypto,
        rest: tx::Crypto,
    },
}

impl<'tx> Selection<'tx> {
    pub(in crate::conn) fn try_prepare(self) -> Result<Prepared<'tx>, Self> {
        let step = match self.commit.0 {
            commit::State::Ready {
                key,
                record,
                rest: None,
            } => {
                return Ok(Prepared {
                    tx: self.tx,
                    action: Action::Ready { key, record },
                });
            }
            commit::State::Probe { key, carriers, .. } => {
                return Ok(Prepared {
                    tx: self.tx,
                    action: Action::Probe { key, carriers },
                });
            }
            commit::State::Fresh { epoch, record } => Insert::Fresh { epoch, record },
            commit::State::Ready {
                key,
                record,
                rest: Some(rest),
            } => Insert::Split { key, record, rest },
        };
        let Some(vacancy) = self.tx.deliveries.entries.probe() else {
            return Err(self);
        };
        Ok(Prepared {
            tx: self.tx,
            action: Action::Insert {
                selection: step,
                vacancy,
            },
        })
    }
}
