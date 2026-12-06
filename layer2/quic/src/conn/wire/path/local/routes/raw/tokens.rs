use crate::{
    conn::wire::path::{peer, reset},
    runtime::mux::{self, router},
};
use dope::runtime::random;
use o3::depot::{
    self, capacity,
    queue::{
        indexed::{lanes::runtime::Fifo, planes::groups},
        links, tagged,
    },
};
use router::routing::issuer;
use std::num::NonZero;

type Rows = capacity::Limit<{ mux::MAX_CONNECTIONS }>;

pub(in super::super) struct Tokens {
    entries: Fifo<reset::Token, groups::Rows<Rows, 2>, groups::Buckets<Rows, 4>, links::raw::List>,
    hash: random::HashSeed,
}

pub(in super::super) struct Matches<'a> {
    tokens: &'a Tokens,
    token: reset::Token,
    endpoint: NonZero<u32>,
    next: Option<links::Index>,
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

    fn index(row: links::Index, ordinal: usize) -> links::Index {
        // SAFETY: two consecutive indexed records belong to each admitted row.
        unsafe { <links::Index as depot::raw::Compact>::from_raw((row.get() * 2 + ordinal) as u32) }
    }

    /// # Safety
    /// This row belongs to the registry that allocated these two token records.
    pub(in super::super) unsafe fn clear(&mut self, row: links::Index) {
        for ordinal in 0..2 {
            let index = Self::index(row, ordinal);
            let node = unsafe { self.entries.nodes().get_unchecked(index.get()) };
            if node.hook.is_linked(index) {
                unsafe { node.hook.unlink(&self.entries, index) };
            }
        }
    }

    /// # Safety
    /// This is the live peer in this registry row, whose two token slots are reserved here.
    pub(in super::super) unsafe fn update(&mut self, row: links::Index, peer: &mut peer::Peer) {
        let Some(tokens) = peer.take_tokens() else {
            return;
        };
        unsafe { self.clear(row) };
        let mut prior = None;
        for (ordinal, token) in tokens.into_iter().flatten().copied().enumerate() {
            if prior.is_some_and(|known| token.matches(known)) {
                continue;
            }
            let index = Self::index(row, ordinal);
            let endpoint = self
                .entries
                .endpoint(self.hash.hash_bytes(token.as_slice()));
            let node = unsafe { self.entries.nodes().get_unchecked(index.get()) };
            unsafe {
                (*node.value.get()).write(token);
                node.hook.push::<true, _>(&self.entries, endpoint, index);
            }
            prior = Some(token);
        }
    }

    pub(in super::super) fn matches(&self, token: reset::Token) -> Matches<'_> {
        let endpoint = self
            .entries
            .endpoint(self.hash.hash_bytes(token.as_slice()));
        let lane = (u32::MAX - endpoint.get()) as usize;
        let next = tagged::raw::Head::first(unsafe {
            depot::raw::TagStore::heads(&self.entries).get_unchecked(lane)
        });
        Matches {
            tokens: self,
            token,
            endpoint,
            next,
        }
    }
}

impl Iterator for Matches<'_> {
    type Item = links::Index;
    fn next(&mut self) -> Option<Self::Item> {
        while let Some(record) = self.next {
            let node = unsafe { self.tokens.entries.nodes().get_unchecked(record.get()) };
            self.next = unsafe { node.hook.next_in(self.endpoint) };
            if unsafe { (&*node.value.get()).assume_init_ref() }.matches(self.token) {
                return Some(links::Index::from(
                    NonZero::<u32>::MIN.saturating_add(record.raw() / 2),
                ));
            }
        }
        None
    }
}
