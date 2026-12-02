use std::marker::PhantomData;

use o3::{
    base::marker::ThreadBound,
    depot::{self, queue::pool},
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

/// Original input and its exact capacity under one unchanged send-map loan.
pub struct Admission<'a, 'd, W: send::raw::Batch<'d>, const TRACKED: usize = 1> {
    owner: W::Admitted,
    map: &'a mut queue::Map<'d>,
    handle: queue::Handle,
    chunks: depot::capacity::Count,
    append: varint::Span,
    next: usize,
    charge: outbound::Charge,
    reconcile: conn::Effects<TRACKED, &'a mut u8>,
}

impl<'d, W: send::raw::Batch<'d>, const TRACKED: usize> Admission<'_, 'd, W, TRACKED> {
    pub fn get(&self) -> &W::Admitted {
        &self.owner
    }

    pub fn wire_bytes(&self) -> usize {
        self.charge.wire_bytes
    }

    pub fn commit(self) {
        use o3::depot::index::Initialized;
        let Self {
            owner,
            map,
            handle,
            chunks,
            append,
            next,
            charge,
            mut reconcile,
        } = self;
        let queue::Map { core, data } = map;
        // SAFETY: the same exclusive map retained this admitted slot unchanged.
        let mut entry: queue::Slot<'_> =
            unsafe { depot::raw::Proof::<_, Initialized<()>>::new((core, handle.0)) }.into();
        // SAFETY: this row and its native lane retain their original fixed domain.
        let lane: pool::raw::Lane<'_, Node<'d>> =
            unsafe { depot::raw::Proof::new((&mut data.lanes, handle.index())) }.into();
        // SAFETY: this private admission retains the original W, count and map.
        // No source or native store mutation escaped the capacity approval.
        let nodes = unsafe { lane.reserve(chunks) };
        let boundary = unsafe { W::publish(owner, nodes) };
        data.budget.commit(charge, &mut data.buffers);
        entry.get_mut().append(append, boundary);
        data.pending = next;
        entry.refresh(&mut data.dirty, true);

        reconcile.insert(conn::Effects::STREAMS);
    }
}

/// The original input whose terminal stream requires disposal, not publication.
pub struct Discard<'a, 'd, W, const TRACKED: usize = 1> {
    owner: W,
    cause: admit::Cause,
    domain: PhantomData<(fn(&'d ()) -> &'d (), ThreadBound)>,
    reconcile: conn::Effects<TRACKED, &'a mut u8>,
}

impl<'d, W, const TRACKED: usize> Discard<'_, 'd, W, TRACKED> {
    pub fn get(&self) -> &W {
        &self.owner
    }

    pub const fn cause(&self) -> admit::Cause {
        self.cause
    }
}

impl<'d, W: send::raw::Batch<'d>, const TRACKED: usize> Discard<'_, 'd, W, TRACKED> {
    pub fn commit(mut self) {
        drop(self.owner.admit());

        self.reconcile.insert(conn::Effects::STREAMS);
    }
}

impl<'d, B: stream::Recv> Streams<'d, B> {
    pub(in crate::conn::stream::state::transmit) fn prepare<'a, T, W, const TRACKED: usize>(
        &'a mut self,
        target: T,
        owner: W,
        params: Option<&param::Set>,
        ready: bool,
        reconcile: &'a mut conn::Effects<TRACKED>,
    ) -> admit::Outcome<'a, 'd, W, T::Error, TRACKED>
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
        let finished = self.is_send_done(id);
        let state = &mut self.state;
        let local = &state.local_initiated;
        let map = &mut state.transmit.map;
        let queue::Map { core, data } = map;
        let table = &mut state.resident;
        let queue::Data {
            lanes,
            pending,
            budget,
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
            let entry = match target.bind(core, table, credit, mode) {
                Ok(Some(entry)) => entry,
                Ok(None) => break 'admit admit::Cause::Retired,
                Err(error) => return admit::Outcome::Failed { owner, error },
            };
            let handle = queue::Handle::from_storage(entry.handle());
            if let Err(cause) = entry.get().open() {
                break 'admit cause;
            }
            let Some(append) = entry.get().pending.try_extend(charge.wire_bytes as u64) else {
                return admit::Outcome::Failed {
                    owner,
                    error: Error::ValueOutOfRange.into(),
                };
            };
            let Some(next) = pending.checked_add(charge.wire_bytes) else {
                return admit::Outcome::Failed {
                    owner,
                    error: Error::ValueOutOfRange.into(),
                };
            };
            if let Err(error) = lanes.check(chunks) {
                return admit::Outcome::Failed {
                    owner,
                    error: Error::Chunks(error).into(),
                };
            }
            drop(entry);
            return admit::Outcome::Admitted(Admission {
                owner: owner.admit(),
                map,
                handle,
                chunks,
                append,
                next,
                charge,
                reconcile: reconcile.as_mut(),
            });
        };
        admit::Outcome::Discarded(Discard {
            owner,
            cause,
            domain: PhantomData,
            reconcile: reconcile.as_mut(),
        })
    }
}
