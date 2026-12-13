use crate::{
    conn::wire::path::{peer, reset},
    runtime::mux::{self, router},
};
use dope::runtime::random;
use o3::depot::{
    capacity,
    queue::{
        indexed::{lanes::runtime::Fifo, planes::groups},
        links, tagged,
    },
};
use router::routing::issuer;

type Rows = capacity::Limit<{ mux::MAX_CONNECTIONS }>;

pub(in super::super) struct Tokens {
    entries: Fifo<reset::Token, groups::Rows<Rows, 2>, groups::Buckets<Rows, 4>, links::raw::List>,
    hash: random::HashSeed,
}

impl Tokens {
    pub(in super::super) fn try_new(
        slots: Rows,
        issuer: &impl issuer::Source,
    ) -> Result<Self, router::Error> {
        let hash = issuer.hash_seed::<{ u64::from_be_bytes(*b"rsthash\0") }>();
        Ok(Self {
            entries: Fifo::try_new(tagged::Domain::bounded(
                groups::Rows::<_, 2>::new(slots),
                groups::Buckets::<_, 4>::new(slots),
            ))
            .map_err(|error| router::Error::Reset {
                capacity: slots,
                error,
            })?,
            hash,
        })
    }

    fn replace(&mut self, row: links::Index, tokens: [Option<&reset::Token>; 2]) {
        let values =
            tokens.map(|slot| slot.map(|token| (self.hash.hash_bytes(token.as_slice()), token)));
        let Ok(()) = self.entries.try_replace(row, values) else {
            unreachable!("row")
        };
    }

    pub(in super::super) fn clear(&mut self, row: links::Index) {
        self.replace(row, [None; 2]);
    }

    pub(in super::super) fn update(&mut self, row: links::Index, peer: &mut peer::Peer) {
        let Some([active, spare]) = peer.take_tokens() else {
            return;
        };
        let tokens = match (active, spare) {
            (Some(a), Some(b)) if !a.matches(*b) => [active, spare],
            _ => [active.or(spare), None],
        };
        self.replace(row, tokens);
    }

    pub(in super::super) fn matches(
        &self,
        token: reset::Token,
    ) -> impl Iterator<Item = links::Index> {
        self.entries
            .bucket(self.hash.hash_bytes(token.as_slice()))
            .filter_map(move |(row, value)| value.matches(token).then_some(row))
    }
}
