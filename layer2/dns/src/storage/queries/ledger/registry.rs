use crate::{
    lookup::error,
    storage::queries::{ledger, stream, tx},
};

pub(in crate::storage::queries) struct Registry<'s> {
    pub(in crate::storage::queries) pending: ledger::Pending<'s>,
    pub(in crate::storage::queries) live: stream::Live,
    pub(in crate::storage::queries) ids: tx::Table<'s>,
    pub(in crate::storage::queries) stream_failure: Option<error::Kind>,
}
