use std::marker::PhantomData;

use o3::{
    base::marker::ThreadBound,
    depot::{self, arena::linked::slots, queue::pool},
};

use crate::{
    conn,
    conn::stream::{
        Access, Error, Streams, resident,
        state::{resident::Table, streams, transmit},
    },
    proto::param,
    stream::{self, outbound, send},
    wire::{
        stream::Id,
        varint::{self, VarInt},
    },
};
use outbound::chunk::Node;
use queue::budget;
use send::admit;
use transmit::queue;

pub(in crate::conn) fn check_copy<'d>(
    queue: &mut queue::Map<'d>,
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
    fn terminal(self, core: &mut queue::Core, table: &Table, local: bool) -> Option<admit::Cause>;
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

    fn terminal(self, core: &mut queue::Core, table: &Table, local: bool) -> Option<admit::Cause> {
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

    fn terminal(self, core: &mut queue::Core, table: &Table, local: bool) -> Option<admit::Cause> {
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

fn terminal(core: &mut queue::Core, slot: Option<u32>, local: bool) -> Option<admit::Cause> {
    match slot {
        Some(slot) => core.bind_at(slot)?.get_mut().open().err(),
        None => local.then_some(admit::Cause::Retired),
    }
}

/// Original input and its debited nodes, with the same exclusive stream owner.
pub struct Admission<'a, 'd, W: send::raw::Batch<'d>, const RECONCILE: bool = false> {
    nodes: slots::Reserve<Node<'d>, slots::Bound<'a, Node<'d>>>,
    owner: W::Admitted,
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

impl<'d, W: send::raw::Batch<'d>, const RECONCILE: bool> Admission<'_, 'd, W, RECONCILE> {
    pub fn get(&self) -> &W::Admitted {
        &self.owner
    }

    pub fn source(&self) -> admit::Source {
        admit::Source::new(self.entry.id())
    }
}

impl<'d, W: send::raw::Batch<'d>, const RECONCILE: bool> Admission<'_, 'd, W, RECONCILE> {
    pub fn commit(self) {
        let Self {
            nodes,
            owner,
            mut entry,
            pending,
            budget,
            buffers,
            dirty,
            append,
            next,
            charge,
            reconcile,
        } = self;
        // SAFETY: this original W retains the exact reservation admitted before
        // its only consuming phase. No mutable source or reservation escaped.
        let boundary = unsafe { W::publish(owner, nodes) };
        budget.commit(charge, buffers);
        entry.get_mut().append(append, boundary);
        *pending = next;
        entry.refresh(dirty, true);
        if RECONCILE {
            reconcile.insert(conn::Effects::STREAMS);
        }
    }
}

/// The original input whose terminal stream requires disposal, not publication.
pub struct Discard<'a, 'd, W, const RECONCILE: bool = false> {
    owner: W,
    source: admit::Source,
    cause: admit::Cause,
    domain: PhantomData<(fn(&'d ()) -> &'d (), ThreadBound)>,
    reconcile: &'a mut conn::Effects,
}

impl<'d, W, const RECONCILE: bool> Discard<'_, 'd, W, RECONCILE> {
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

impl<'d, W: send::raw::Batch<'d>, const RECONCILE: bool> Discard<'_, 'd, W, RECONCILE> {
    pub fn commit(self) {
        drop(self.owner.admit());
        if RECONCILE {
            self.reconcile.insert(conn::Effects::STREAMS);
        }
    }
}

impl<'d, B: stream::Recv> Streams<'d, B> {
    pub(in crate::conn::stream::state::transmit) fn prepare<'a, T, W, const RECONCILE: bool>(
        &'a mut self,
        target: T,
        owner: W,
        params: Option<&param::Set>,
        ready: bool,
        reconcile: &'a mut conn::Effects,
    ) -> admit::Outcome<'a, 'd, W, T::Error, RECONCILE>
    where
        T: Target,
        W: send::raw::Batch<'d>,
    {
        let id = target.id();
        if let Err(error) = self.validate(id, Access::Send, ready) {
            return admit::Outcome::Failed {
                owner,
                error: error.into(),
            };
        }
        let source = admit::Source::new(id);
        let finished = self.is_send_done(id);
        let state = &mut self.state;
        let local = &state.local_initiated;
        let queue::Map { core, data } = &mut state.transmit.map;
        let table = &mut state.resident;
        let queue::Data {
            lanes,
            pending,
            budget,
            buffers,
            dirty,
            ..
        } = data;
        let cause = 'admit: {
            if finished {
                break 'admit admit::Cause::PeerRetired;
            }
            let (wire_bytes, resident_bytes, segments, chunks) = match owner.demand() {
                Ok(demand) => demand,
                Err(error) => {
                    return admit::Outcome::Failed {
                        owner,
                        error: Error::Demand(error.into()).into(),
                    };
                }
            };
            let charge = outbound::Charge {
                wire_bytes,
                resident_bytes,
                segments,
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
                        owner,
                        error: Error::ValueOutOfRange.into(),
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
                return admit::Outcome::Failed {
                    owner,
                    error: Error::ValueOutOfRange.into(),
                };
            };
            let (_, append) = append.into_parts();
            let Some(next) = pending.checked_add(charge.wire_bytes) else {
                return admit::Outcome::Failed {
                    owner,
                    error: Error::ValueOutOfRange.into(),
                };
            };
            // SAFETY: this entry and its lane are the original inseparable fixed domains.
            let lane: pool::Lane<'_, Node<'d>> =
                unsafe { depot::raw::Proof::new((lanes, handle.index())) }.into();
            let nodes = match lane.try_reserve(chunks) {
                Ok(nodes) => nodes,
                Err(error) => {
                    return admit::Outcome::Failed {
                        owner,
                        error: Error::Chunks(error).into(),
                    };
                }
            };
            return admit::Outcome::Admitted(Admission {
                nodes,
                owner: owner.admit(),
                entry,
                pending,
                budget,
                buffers,
                dirty,
                append,
                next,
                charge,
                reconcile,
            });
        };
        admit::Outcome::Discarded(Discard {
            owner,
            source,
            cause,
            domain: PhantomData,
            reconcile,
        })
    }
}
