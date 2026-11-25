use crate::conn::{
    machine::storage::demand,
    output::delivery,
    stream::state::transmit::{
        self,
        log::{self, journal, links},
        queue,
    },
};
use crate::stream::outbound;
use journal::reserves::Insert;
use links::topology::{Member, Tables};
use o3::depot::index::Initialized;
use o3::depot::queue::indexed::keyed;
use o3::{buffer, depot};
use std::mem;

struct Groups<'a> {
    table: &'a mut demand::Table<log::Group, log::GroupTag, { u32::MAX }>,
    send: queue::Handle,
}

// SAFETY: only the admitted scope constructs this consuming group vacancy,
// once per original Fresh entry; the reserve grew both tables for that bound.
unsafe impl<'a> demand::raw::Owner<{ u32::MAX }> for Groups<'a> {
    type Value = log::Group;
    type Tag = log::GroupTag;
    type Plane = ();
    type Output = (
        &'a mut demand::Table<log::Group, log::GroupTag, { u32::MAX }>,
        (),
    );
    type Context = queue::Handle;

    fn parts(
        &mut self,
    ) -> (
        &mut demand::Table<Self::Value, Self::Tag, { u32::MAX }>,
        Self::Context,
    ) {
        (self.table, self.send)
    }

    fn finish(self) -> Self::Output {
        (self.table, ())
    }
}

impl super::Written {
    pub(super) fn commit<D: buffer::raw::Segment>(
        self,
        transmit: &mut transmit::State<D>,
    ) -> delivery::StreamKey {
        use demand::raw::Owner as _;

        let Self { owner, written } = self;
        // SAFETY: the frozen packet selection retains the issuing map and
        // its original occupied generation until this frame is published.
        let live = unsafe {
            depot::raw::Proof::<(_, _), Initialized<Insert>>::new((&mut transmit.map, owner))
        };
        let mut sender: queue::Occupied<'_, D, Insert> = live.into();
        let (send, owner) = sender.delivery_group();
        let journal::Journal {
            storage: Tables { nodes, groups },
            queues,
            ledger,
            retry_work: work,
        } = &mut transmit.deliveries;
        let group = match *owner {
            Some(id) => groups.entry(id.key()),
            None => demand::Entry::Stale(groups),
        };
        let group = match group {
            demand::Entry::Occupied(group) if group.get().active && group.get().owner == send => {
                group
            }
            group => {
                let table = match group {
                    demand::Entry::Occupied(group) => group.into_table(),
                    demand::Entry::Stale(table) => table,
                };
                let live = Groups { table, send }.insert();
                let group = demand::Occupied::project(live).0;
                *owner = Some(log::GroupId::new(group.key()));
                group
            }
        };
        let live = Nodes {
            nodes,
            group,
            queues,
            ledger,
            work,
            written: &written,
        }
        .insert();
        let (mut node, (mut group, queues, ledger, _)) = demand::Occupied::project(live);
        ledger.active += 1;
        let key = node.key();
        if group.get().nodes.inflight.is_empty() {
            unsafe {
                keyed::Slot::from_source(depot::raw::Proof::new(Member {
                    entry: &mut group,
                    queue: &queues.probe.chain,
                }))
            }
            .push::<false>();
        }
        unsafe {
            keyed::Slot::from_source(depot::raw::Proof::new(Member {
                entry: &mut node,
                queue: &group.get().nodes.all,
            }))
        }
        .push::<false>();
        unsafe {
            keyed::Slot::from_source(depot::raw::Proof::new(Member {
                entry: &mut node,
                queue: &group.get().nodes.inflight,
            }))
        }
        .push::<false>();
        group.get_mut().len += 1;
        sender.publish(written);
        key
    }
}

struct Nodes<'a, 'written> {
    nodes: &'a mut demand::Table<log::Node, log::NodeTag, { u32::MAX }>,
    group: demand::Occupied<'a, log::Group, log::GroupTag, { u32::MAX }>,
    queues: &'a mut journal::Queues,
    ledger: &'a mut journal::Ledger,
    work: &'a mut log::RetryLedger,
    written: &'written outbound::Written,
}

// SAFETY: the occupied sender publishes only its original frame from an admitted
// scope. The node and ledger budget cannot change outside that scope.
unsafe impl<'a, 'written> demand::raw::Owner<{ u32::MAX }> for Nodes<'a, 'written> {
    type Value = log::Node;
    type Tag = log::NodeTag;
    type Plane = Insert;
    type Output = log::Insertion<'a, ()>;
    type Context = (log::GroupId, &'written outbound::Written);

    fn parts(
        &mut self,
    ) -> (
        &mut demand::Table<Self::Value, Self::Tag, { u32::MAX }>,
        Self::Context,
    ) {
        (
            self.nodes,
            (log::GroupId::new(self.group.key()), self.written),
        )
    }

    fn finish(self) -> Self::Output {
        let Self {
            nodes,
            group,
            queues,
            ledger,
            work,
            written: _,
        } = self;
        (nodes, (group, queues, ledger, work))
    }
}

const _: () = assert!(mem::size_of::<Groups<'static>>() == 2 * mem::size_of::<usize>());
