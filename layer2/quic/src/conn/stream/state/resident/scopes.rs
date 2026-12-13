use crate::conn::stream::{
    resident::{self, slot},
    state,
};
use o3::depot::capacity::Full;
use o3::depot::map::{self, keyed::spool::scope};
use slot::store::recv::map::{Side, views};
use state::resident::{
    Store, events,
    node::{self, Node},
    table,
};

pub(in crate::conn) struct Scope<'a, 'id> {
    core: scope::Scope<'a, 'id, Store>,
}

pub(in crate::conn) struct Committed<'a, 'id>(Scope<'a, 'id>);

pub(in crate::conn) struct Lease<'id>(scope::Lease<'id, Store>);

pub(in crate::conn) struct Fresh<'id> {
    lease: Lease<'id>,
    fresh: Option<scope::Fresh<'id, Store, Store>>,
}

pub(in crate::conn) struct Canceled<'a, 'id> {
    core: scope::Retire<'a, 'id, Store>,
}

pub(in crate::conn) enum Entry<'id> {
    Occupied { lease: Lease<'id>, slot: u32 },
    Vacant(Fresh<'id>),
    Unavailable,
}

impl<'a, 'id> Scope<'a, 'id> {
    pub(super) fn new(core: scope::Scope<'a, 'id, Store>) -> Self {
        Self { core }
    }

    pub(in crate::conn) fn claim(
        &mut self,
        claim: views::Claim,
    ) -> Result<Entry<'id>, resident::Stale> {
        let (key, id) = claim.into_parts();
        let name = id.bounded();
        let lease = match key {
            Some(key) => match self.core.exact(key.0, name) {
                Some(lease) => lease,
                None => {
                    let actual = self.core.find(name).map(resident::Key);
                    return Err(resident::Stale::new(resident::Local::new(id, key), actual));
                }
            },
            None => match self.core.entry(name) {
                Ok(map::Entry::Occupied(lease)) => lease,
                Ok(map::Entry::Vacant(free)) => {
                    let (lease, fresh) = free.insert(Node::new()).publish();
                    return Ok(Entry::Vacant(Fresh {
                        lease: Lease(lease),
                        fresh: Some(fresh),
                    }));
                }
                Err(Full) => return Ok(Entry::Unavailable),
            },
        };
        Ok(match self.core.get_mut(&lease).receive & node::SLOT_MASK {
            node::SLOT_NONE => Entry::Vacant(Fresh {
                lease: Lease(lease),
                fresh: None,
            }),
            node::SLOT_CLAIMED => Entry::Unavailable,
            slot => Entry::Occupied {
                lease: Lease(lease),
                slot,
            },
        })
    }

    pub(in crate::conn) fn cancel(self) -> Canceled<'a, 'id> {
        Canceled {
            core: self.core.retire(),
        }
    }

    pub(in crate::conn) fn commit(self) -> Committed<'a, 'id> {
        Committed(self)
    }
}

impl<'id> Committed<'_, 'id> {
    pub(in crate::conn) fn bind(
        &mut self,
        vacant: Fresh<'id>,
        handle: slot::Handle<Side>,
    ) -> Lease<'id> {
        let word = &mut self.0.core.get_mut(&vacant.lease.0).receive;
        *word = *word & node::EVENT | handle.index();
        vacant.lease
    }

    pub(in crate::conn) fn hold(&mut self, lease: &Lease<'id>) -> (events::Hold, resident::Key) {
        let key = resident::Key(self.0.core.key(&lease.0));
        let word = &mut self.0.core.get_mut(&lease.0).receive;
        let hold = if *word & node::EVENT != 0 {
            events::Hold::Pending
        } else {
            *word |= node::EVENT;
            events::Hold::Added
        };
        (hold, key)
    }

    pub(in crate::conn) fn refund(&mut self, lease: &Lease<'id>) {
        self.0.core.get_mut(&lease.0).receive &= !node::EVENT;
    }
}

impl<'id> Canceled<'_, 'id> {
    pub(in crate::conn) fn remove(&mut self, fresh: Fresh<'id>) {
        if let Some(fresh) = fresh.fresh {
            table::retire_idle(self.core.occupied(fresh));
        }
    }
}

const _: () = {
    assert!(size_of::<Scope<'static, 'static>>() == size_of::<usize>());
    assert!(size_of::<Lease<'static>>() == size_of::<u32>());
    assert!(size_of::<Fresh<'static>>() == size_of::<u64>());
};
