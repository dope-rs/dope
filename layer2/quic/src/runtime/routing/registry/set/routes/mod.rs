use std::num::NonZero;

use o3::{
    base::num::bounded,
    depot::{
        self,
        index::Initialized,
        queue::{links, tagged},
    },
};

use crate::{
    conn::{
        self,
        wire::path::{self, local::Assigned},
    },
    runtime::{
        mux,
        routing::{
            self,
            registry::{self, set::Live},
        },
    },
    stream,
    wire::packet::cid,
};
use mux::router::routing::issuer;

pub(in crate::runtime::routing::registry) mod claims;
pub(in crate::runtime::routing::registry) mod issues;
pub(super) mod node;

#[derive(Default)]
pub(in crate::runtime) struct Epoch {
    generation: u32,
    used: bool,
}

impl Epoch {
    pub(in crate::runtime) const fn get(&self) -> u32 {
        self.generation
    }

    pub(in crate::runtime) fn matches(&self, epoch: u32) -> bool {
        self.used && self.generation == epoch
    }

    pub(in crate::runtime) fn next(&self) -> Option<u32> {
        if self.used {
            self.generation.checked_add(1)
        } else {
            Some(0)
        }
    }

    pub(in crate::runtime) fn issue(&mut self) -> u32 {
        // The private FREE front retains next() admission until this write.
        self.generation = self.generation.wrapping_add(u32::from(self.used));
        self.used = true;
        self.generation
    }
}

pub(super) fn parent(index: links::Index) -> links::Index {
    const {
        assert!(mux::MAX_CONNECTIONS <= u16::MAX as usize + 1);
        assert!(crate::conn::MAX_ACTIVE_CONNECTION_IDS < 16);
    };
    let row = (index.get() >> 4) as u32;
    // SAFETY: every private chain index was packed from an admitted slot by node::pack.
    let row = unsafe { bounded::raw::u32::<0, { mux::MAX_CONNECTIONS as u32 - 1 }>(row) };
    row.into()
}

/// A linked child retains its initialized parent and Assigned cell in this same root.
pub(super) unsafe fn assigned<'loan, 'storage, 'id, 'd, C, const DOMAIN: u8, B, T>(
    source: &'loan Live<'storage, 'id, 'd, C, DOMAIN, B, T>,
    index: links::Index,
) -> &'loan Assigned
where
    B: stream::Recv,
{
    let slot: &'loan registry::Slot<'d, C, DOMAIN, B, T> = unsafe {
        depot::raw::Proof::<_, Initialized<Live<'storage, 'id, 'd, C, DOMAIN, B, T>>>::new((
            source,
            parent(index),
        ))
    }
    .into();
    unsafe { depot::raw::Proof::<_, Initialized<Assigned>>::new((slot, index)) }.into()
}

/// Both loans belong to the same unchanged registry.
pub(super) unsafe fn scan<'d, C, const DOMAIN: u8, B, T>(
    source: &Live<'_, '_, 'd, C, DOMAIN, B, T>,
    table: &registry::Table,
    bytes: &[u8],
    hash: u64,
) -> Option<(links::Index, Option<path::LocalCidKey>)>
where
    B: stream::Recv,
{
    use tagged::raw::Head as _;
    let heads = table.heads();
    let lane = hash as usize & (heads.len() - 1);
    // Table admits a nonempty power-of-two extent <= MAX_CONNECTIONS * 2.
    // The masked lane is within it and below u32::MAX.
    let endpoint = unsafe { NonZero::new_unchecked(u32::MAX - lane as u32) };
    let mut next = unsafe { heads.get_unchecked(lane) }.first();
    while let Some(index) = next {
        let value = unsafe { assigned(source, index) };
        if value.value().as_slice() == bytes {
            return Some((index, value.local()));
        }
        next = unsafe { value.hook().next_in(endpoint) };
    }
    None
}

/// The private caller retains the same original nonempty power-of-two head allocation.
unsafe fn endpoint<S>(owner: &S, hash: u64) -> tagged::Endpoint<&S>
where
    S: depot::raw::TagStore<Head = links::List, Heads = [links::List]>,
{
    let lane = hash as usize & (owner.heads().len() - 1);
    unsafe { depot::raw::Proof::<_, Initialized<tagged::Endpoint<&S>>>::new((owner, lane)) }.into()
}

const CAPACITY: usize = conn::MAX_ACTIVE_CONNECTION_IDS + 1;

pub(in crate::runtime) struct Route<'id> {
    value: cid::Id,
    hash: u64,
    root: std::marker::PhantomData<fn(&'id ()) -> &'id ()>,
}

impl<'id> Route<'id> {
    pub(super) fn new<'d, C, const DOMAIN: u8, B, T>(
        _: &registry::Live<'_, 'id, 'd, C, DOMAIN, B, T>,
        value: cid::Id,
        hash: u64,
    ) -> Self
    where
        B: stream::Recv,
    {
        Self {
            value,
            hash,
            root: std::marker::PhantomData,
        }
    }

    pub(in crate::runtime) const fn value(&self) -> cid::Id {
        self.value
    }

    pub(in crate::runtime) const fn hash(&self) -> u64 {
        self.hash
    }
}

/// Both loans and the active count belong to the same unchanged registry.
pub(super) unsafe fn next<'id, 'd, C, const DOMAIN: u8, B, T, R, G>(
    slots: &registry::Live<'_, 'id, 'd, C, DOMAIN, B, T>,
    table: &registry::Table,
    active: usize,
    route: &R,
    issuer: &mut G,
    excluded: Option<&[u8]>,
) -> Option<Route<'id>>
where
    B: stream::Recv,
    R: routing::LocalRoute,
    G: issuer::Source,
{
    let mut left = active * CAPACITY + 1 + usize::from(excluded.is_some());
    while left != 0 {
        left -= 1;
        let value = route.issue(issuer.entropy()?);
        if excluded.is_some_and(|excluded| value.as_slice() == excluded) {
            continue;
        }
        let hash = table.hash(value.as_slice());
        if unsafe { scan(slots, table, value.as_slice(), hash) }.is_none() {
            return Some(Route::new(slots, value, hash));
        }
    }
    None
}

const _: () = {
    assert!(mux::MAX_CONNECTIONS <= (usize::MAX - 2) / CAPACITY);
};
