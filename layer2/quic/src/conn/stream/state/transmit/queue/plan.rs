use std::marker::PhantomData;

use o3::{
    base::marker::ThreadBound,
    buffer,
    depot::{self, arena::linked::slots, queue::pool},
};

use crate::{
    conn,
    conn::stream::{Access, Error, resident, state::{resident::Table, streams, transmit}},
    proto::param,
    stream::{self, outbound, send},
    wire::{stream::Id, varint::{self, VarInt}},
};
use queue::budget;
use send::admit;
use transmit::queue;
use outbound::chunk::Node;

pub(in crate::conn) fn check_copy<D: buffer::raw::Segment>(
    queue: &mut queue::Map<D>,
    data: &[u8],
) -> Result<(), Error> {
    queue
        .data
        .budget
        .admit(outbound::Charge::for_copy(data))
        .map_err(|error| match error {
            budget::Denied::Blocked => Error::Capacity,
            budget::Denied::TooLarge => Error::ValueOutOfRange,
        })
}

pub(in crate::conn) trait Target: Copy {
    type Error: From<Error>;

    fn id(self) -> Id;
    fn terminal(
        self,
        core: &mut queue::Core,
        table: &Table,
        local: bool,
    ) -> Option<admit::Cause>;
    fn bind<'a>(
        self,
        core: &'a mut queue::Core,
        table: &mut Table,
        credit: VarInt,
        mode: queue::Preparation,
    ) -> Result<Option<queue::Slot<'a>>, Self::Error>;
}

impl Target for Id {
    type Error = Error;

    fn id(self) -> Id {
        self
    }

    fn terminal(
        self,
        core: &mut queue::Core,
        table: &Table,
        local: bool,
    ) -> Option<admit::Cause> {
        terminal(core, table.find::<true>(self).map(|(_, slot)| slot), local)
    }

    fn bind<'a>(
        self,
        core: &'a mut queue::Core,
        table: &mut Table,
        credit: VarInt,
        mode: queue::Preparation,
    ) -> Result<Option<queue::Slot<'a>>, Error> {
        Ok(core
            .try_prepared(queue::Id::new(self), None, credit, mode, table)?
            .map(|(_, entry)| entry))
    }
}

impl Target for resident::Local {
    type Error = resident::Error;

    fn id(self) -> Id {
        self.id()
    }

    fn terminal(
        self,
        core: &mut queue::Core,
        table: &Table,
        local: bool,
    ) -> Option<admit::Cause> {
        terminal(core, table.try_slot::<true>(self).ok()?, local)
    }

    fn bind<'a>(
        self,
        core: &'a mut queue::Core,
        table: &mut Table,
        credit: VarInt,
        mode: queue::Preparation,
    ) -> Result<Option<queue::Slot<'a>>, resident::Error> {
        core.try_live(self, credit, mode, table)
    }
}

fn terminal(
    core: &mut queue::Core,
    slot: Option<u32>,
    local: bool,
) -> Option<admit::Cause> {
    match slot {
        Some(slot) => core.bind_at(slot)?.get_mut().open().err(),
        None => local.then_some(admit::Cause::Retired),
    }
}

/// Original input and its debited nodes, with the same exclusive stream owner.
pub struct Admission<'a, D: buffer::raw::Segment, W, const RECONCILE: bool = false> {
    nodes: slots::Reserve<Node<D>, slots::Bound<'a, Node<D>>>,
    owner: W,
    entry: queue::Slot<'a>,
    pending: &'a mut usize,
    budget: &'a mut budget::Budget,
    buffers: &'a mut outbound::BufferCache,
    dirty: &'a mut bool,
    append: varint::Span,
    next: usize,
    charge: outbound::Charge,
    reconcile: &'a mut conn::Effects,
}

impl<D: buffer::raw::Segment, W, const RECONCILE: bool>
    Admission<'_, D, W, RECONCILE>
{
    pub fn get(&self) -> &W {
        &self.owner
    }

    pub fn source(&self) -> admit::Source {
        admit::Source::new(self.entry.id())
    }
}

impl<'a, D: buffer::raw::Segment, W: send::raw::Batch<D>, const RECONCILE: bool>
    Admission<'a, D, W, RECONCILE>
{
    pub fn into_parts(self) -> Admission<'a, D, send::Parts<D>, RECONCILE> {
        let Self {
            nodes, owner, entry, pending, budget, buffers, dirty,
            append, next, charge, reconcile,
        } = self;
        Admission {
            nodes,
            owner: owner.into_parts(),
            entry,
            pending,
            budget,
            buffers,
            dirty,
            append,
            next,
            charge,
            reconcile,
        }
    }
}

impl<D: buffer::raw::Segment, const RECONCILE: bool>
    Admission<'_, D, send::Parts<D>, RECONCILE>
{
    pub const fn boundary(&self) -> send::Boundary {
        self.owner.boundary
    }

    pub fn retained(&self) -> impl Iterator<Item = &D> {
        let first = match &self.owner.first {
            send::Buffer::Retained(owner) if !owner.as_ref().is_empty() => Some(owner),
            _ => None,
        };
        let buffer = match &self.owner.tail {
            Some(send::Tail::Buffer(send::Buffer::Retained(owner)))
                if !owner.as_ref().is_empty() => Some(owner),
            _ => None,
        };
        let chain = match &self.owner.tail {
            Some(send::Tail::Chain(chain)) => Some(chain.as_chain()),
            _ => None,
        };
        first
            .into_iter()
            .chain(buffer)
            .chain(chain.into_iter().flat_map(|chain| chain.segments()))
    }

    pub fn commit(self) {
        let Self {
            nodes, owner, mut entry, pending, budget, buffers, dirty,
            append, next, charge, reconcile,
        } = self;
        let (first, tail, boundary) = owner.into_tail();
        let first = (!first.is_empty()).then_some(Node::Buffer(first));
        let tail = match tail {
            None => None,
            Some(send::Tail::Buffer(buffer)) => {
                (!buffer.is_empty()).then_some(Node::Buffer(buffer))
            }
            Some(send::Tail::Chain(chain)) => Some(Node::Segments(chain.into())),
        };
        // SAFETY: the original Batch's unchanged demand admitted this exact reservation.
        // Its Parts produce zero nodes for empty buffers and one for each nonempty
        // buffer or chain; all nodes are yielded once without a fallible operation.
        unsafe { nodes.append([first, tail].into_iter().flatten()) };
        budget.commit(charge, buffers);
        entry.get_mut().stream.append(append, boundary);
        *pending = next;
        entry.refresh(dirty, true);
        if RECONCILE {
            reconcile.insert(conn::Effects::STREAMS);
        }
    }
}

/// The original input whose terminal stream requires disposal, not publication.
pub struct Discard<'a, D: buffer::raw::Segment, W, const RECONCILE: bool = false> {
    owner: W,
    source: admit::Source,
    cause: admit::Cause,
    domain: PhantomData<(fn(D) -> D, ThreadBound)>,
    budget: &'a mut budget::Budget,
    buffers: &'a mut outbound::BufferCache,
    reconcile: &'a mut conn::Effects,
}

impl<D: buffer::raw::Segment, W, const RECONCILE: bool> Discard<'_, D, W, RECONCILE> {
    pub fn get(&self) -> &W {
        &self.owner
    }

    pub const fn source(&self) -> admit::Source {
        self.source
    }

    pub const fn cause(&self) -> admit::Cause {
        self.cause
    }
}

impl<D: buffer::raw::Segment, W: send::raw::Batch<D>, const RECONCILE: bool>
    Discard<'_, D, W, RECONCILE>
{
    pub fn commit(self) {
        self.budget.recycle(self.buffers, self.owner.into_parts());
        if RECONCILE {
            self.reconcile.insert(conn::Effects::STREAMS);
        }
    }
}

impl<'a, B: stream::Recv, D: buffer::raw::Segment> transmit::Sender<'a, B, D> {
    pub(in crate::conn::stream::state::transmit) fn prepare<T, W, const RECONCILE: bool>(
        self,
        target: T,
        owner: W,
        params: Option<&param::Set>,
        ready: bool,
        reconcile: &'a mut conn::Effects,
    ) -> admit::Outcome<'a, D, W, T::Error, RECONCILE>
    where
        T: Target,
        W: send::raw::Batch<D>,
    {
        let id = target.id();
        if let Err(error) = self.validate(id, Access::Send, ready) {
            return admit::Outcome::Failed { owner, error: error.into() };
        }
        let source = admit::Source::new(id);
        let finished = self.is_send_done(id);
        let state = &mut self.streams.state;
        let local = &state.local_initiated;
        let queue::Map { core, data } = &mut state.transmit.map;
        let table = &mut state.resident;
        let queue::Data { lanes, pending, budget, buffers, dirty, .. } = data;
        let cause = 'admit: {
            if finished {
                break 'admit admit::Cause::PeerRetired;
            }
            let demand = match owner.demand() {
                Ok(demand) => demand,
                Err(error) => {
                    return admit::Outcome::Failed { owner, error: Error::Demand(error).into() };
                }
            };
            let charge = outbound::Charge {
                wire_bytes: demand.wire_bytes,
                resident_bytes: demand.resident_bytes,
                segments: demand.segments,
            };
            let stream = streams::Relative::new(id, local.next[0].initiator());
            if let Err(denied) = budget.check(charge) {
                if let Some(cause) = target.terminal(core, table, stream.is_local()) {
                    break 'admit cause;
                }
                return match denied {
                    budget::Denied::Blocked => {
                        budget.block();
                        admit::Outcome::Blocked { owner }
                    }
                    budget::Denied::TooLarge => admit::Outcome::Failed {
                        owner, error: Error::ValueOutOfRange.into(),
                    },
                };
            }
            let credit = queue::Entry::limit(params, stream);
            let mode = queue::Preparation::new(stream);
            let mut entry = match target.bind(core, table, credit, mode) {
                Ok(Some(entry)) => entry,
                Ok(None) => break 'admit admit::Cause::Retired,
                Err(error) => return admit::Outcome::Failed { owner, error },
            };
            let handle = queue::Handle::from_storage(entry.handle());
            let open = match entry.get_mut().open() {
                Ok(open) => open,
                Err(cause) => break 'admit cause,
            };
            let Some(append) = open.plan_append(charge.wire_bytes) else {
                return admit::Outcome::Failed { owner, error: Error::ValueOutOfRange.into() };
            };
            let (_, append) = append.into_parts();
            let Some(next) = pending.checked_add(charge.wire_bytes) else {
                return admit::Outcome::Failed { owner, error: Error::ValueOutOfRange.into() };
            };
            // SAFETY: this entry and its lane are the original inseparable fixed domains.
            let lane: pool::Lane<'_, Node<D>> =
                unsafe { depot::raw::Proof::new((lanes, handle.index())) }.into();
            let nodes = match lane.try_reserve(demand.chunks) {
                Ok(nodes) => nodes,
                Err(error) => {
                    return admit::Outcome::Failed { owner, error: Error::Chunks(error).into() };
                }
            };
            return admit::Outcome::Admitted(Admission {
                nodes, owner, entry, pending, budget, buffers, dirty,
                append, next, charge, reconcile,
            });
        };
        admit::Outcome::Discarded(Discard {
            owner, source, cause, domain: PhantomData, budget, buffers, reconcile,
        })
    }
}
