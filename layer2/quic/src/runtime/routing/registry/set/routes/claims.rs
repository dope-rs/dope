use o3::{
    depot::{self, array, index::Initialized},
    mem::{self, slot},
};

use crate::{
    conn::wire::path::local::Assigned,
    runtime::routing::registry::{
        self, Key,
        set::{
            routes::node::{Node, pack},
            scope::Scope,
        },
    },
    stream,
};

impl<'storage, 'id, 'd, C, const DOMAIN: u8, B: stream::Recv, T>
    Scope<'storage, 'id, 'd, C, DOMAIN, B, T>
{
    pub(in crate::runtime) fn publish(
        &mut self,
        key: Key<'id>,
        local: registry::Route<'id>,
        alias: Option<registry::Route<'id>>,
    ) {
        use depot::raw::TagEntry as _;
        self.entries.counts.active += 1;
        self.reset_flush();
        let index = pack(key, array::Index::at::<0>());
        {
            let slot = self.entries.source.get_mut(key.0);
            let mut assigned: mem::raw::Occupied<'_, Assigned> =
                unsafe { depot::raw::Proof::<_, Initialized<Assigned>>::new((slot, index)) }.into();
            let key = assigned.get().local();
            *assigned.get_mut() = Assigned::new(local.value(), key, index);
        }
        let node = Node {
            owner: self,
            row: key,
            index,
            hash: local.hash(),
        };
        let Node { owner, .. } = unsafe { node.vacant() }.push::<true>().into_inner();
        if let Some(alias) = alias {
            let index = pack(
                key,
                array::Index::at::<{ crate::conn::MAX_ACTIVE_CONNECTION_IDS }>(),
            );
            {
                let slot = owner.entries.source.get_mut(key.0);
                let cell: &mut slot::Storage<Assigned> = unsafe {
                    depot::raw::Proof::<_, Initialized<slot::Storage<Assigned>>>::new((slot, index))
                }
                .into();
                *cell = slot::Storage::filled(Assigned::new(alias.value(), None, index), ());
            }
            let node = Node {
                owner,
                row: key,
                index,
                hash: alias.hash(),
            };
            unsafe { node.vacant() }.push::<true>();
        }
    }
}
