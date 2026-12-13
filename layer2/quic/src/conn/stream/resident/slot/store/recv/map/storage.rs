use crate::conn::stream::resident::slot::store::recv::map::{Side, sealed::publish, views};
use crate::conn::{
    self,
    stream::{
        event::queue::{self, readable},
        resident::slot::{self, store::recv},
        state::{State, resident::scopes},
    },
    wire::ingress::frames::record::{self, sources},
};
use crate::{
    errors::detail,
    stream::{Recv, RecvBuffer},
    wire::ranges::{Mask, plan::Plan},
};
use o3::depot::map::Entry;
use o3::{
    alloc,
    base::{cell::region, marker::ThreadBound},
    depot::{array::init::Rows, capacity},
};
use std::{iter::once, mem};

pub(super) struct Bound<'table, 'body, B: Recv> {
    pub(super) index: slot::Index,
    pub(super) resident: Entry<scopes::Lease<'table>, scopes::Fresh<'table>>,
    pub(super) data: recv::Prepared<'body, B>,
}

pub(super) struct Pending<'a, 'id, 'body, B: Recv, V> {
    pub(super) table: scopes::Scope<'a, 'id>,
    pub(super) storage: &'a mut slot::Table<Side, recv::Entry<B>, Option<readable::Handle>>,
    pub(super) values: Rows<'a, 'a, Bound<'id, 'body, B>, V>,
}

const WORDS: usize = {
    let owned = mem::size_of::<Bound<'_, '_, Vec<u8>>>();
    let adaptive = mem::size_of::<Bound<'_, '_, RecvBuffer<'_, true>>>();
    let retained = mem::size_of::<Bound<'_, '_, RecvBuffer<'_, false>>>();
    let bytes = if owned > adaptive { owned } else { adaptive };
    let bytes = if bytes > retained { bytes } else { retained };
    bytes.div_ceil(mem::size_of::<usize>())
};

/// Uninitialized memory reused by one serialized receive workspace.
pub(in crate::conn) struct Storage {
    block: Box<[mem::MaybeUninit<[usize; WORDS]>; conn::MAX_FRAMES_PER_PACKET]>,
    _bound: ThreadBound,
}

const _: () = {
    assert!(mem::size_of::<Storage>() == mem::size_of::<usize>());
    assert!(mem::size_of::<[usize; WORDS]>() == mem::size_of::<Bound<'_, '_, RecvBuffer<'_>>>());
};

impl Storage {
    pub(in crate::conn) fn try_new() -> Result<Self, alloc::Exhausted> {
        const {
            assert!(conn::MAX_FRAMES_PER_PACKET != 0);
        }
        Ok(Self {
            block: alloc::Global.try_fixed()?,
            _bound: ThreadBound::NEW,
        })
    }

    pub(in crate::conn) fn shadow(&mut self) -> Plan<'_> {
        Plan::from(&mut *self.block)
    }

    pub(in crate::conn) fn receive<'wire, B: Recv, S: sources::Backing<B>>(
        &mut self,
        state: &mut State<'_, B>,
        records: &record::Records<'_, '_, '_, 'wire, '_, '_, '_, '_>,
        backing: &S,
        ranges: &Mask,
        events: &mut queue::Permit<'_>,
    ) -> Result<(), detail::Streams> {
        let local = state.local();
        let map = &mut state.receive.map;
        region::Seed::scope(&mut state.resident, |seed, registry| {
            let mut stray = None;
            let body = records.body();
            let mut pending = Pending {
                table: registry.scope(seed),
                storage: &mut map.core.storage,
                values: Rows::new(&mut self.block, records.source()),
            };
            let mut slots = 0;
            let result = 'prepare: {
                while let Some(row) = pending.values.row() {
                    let Some((id, indices, reserve)) = records.group(*row.source()) else {
                        continue;
                    };
                    let mut frames = indices.iter().filter_map(|&index| {
                        let stream = records.get(index).stream()?;
                        let frame = *index.as_inner() as usize;
                        Some(
                            sources::Payload::try_new(body, stream.data(), stream.payload.range())
                                .map(|payload| (frame, stream, payload))
                                .map_err(|error| detail::Stream::Backing { frame, error }),
                        )
                    });
                    let first = match frames.next() {
                        Some(Ok(first)) => first,
                        Some(Err(error)) => {
                            break 'prepare Err(detail::Scope::Prepare { id, error });
                        }
                        None => continue,
                    };
                    let binding = match pending.table.claim(views::Claim(first.1.key, id)) {
                        Ok(binding) => binding,
                        Err(error) => break 'prepare Err(detail::Scope::Stale(error)),
                    };
                    let (mut entry, resident) = match binding {
                        scopes::Entry::Occupied { lease, slot } => {
                            let Some(entry) = pending.storage.bind_at(slot) else {
                                break 'prepare Err(detail::Scope::Slot { id });
                            };
                            let actual = entry.id();
                            if actual != id {
                                break 'prepare Err(detail::Scope::Identity {
                                    expected: id,
                                    actual,
                                });
                            }
                            (entry, Entry::Occupied(lease))
                        }
                        scopes::Entry::Vacant(vacant) => {
                            let Some(entry) = pending.storage.insert(id, ()) else {
                                stray = Some(vacant);
                                break 'prepare Err(detail::Scope::Full { id });
                            };
                            (entry, Entry::Vacant(vacant))
                        }
                        scopes::Entry::Unavailable => {
                            break 'prepare Err(detail::Scope::Slot { id });
                        }
                    };
                    let data = match prepare(
                        entry.get_mut(),
                        once(Ok(first)).chain(frames),
                        backing,
                        ranges,
                        reserve,
                        &mut slots,
                    ) {
                        Ok(data) => data,
                        Err(error) => {
                            if let Entry::Vacant(vacant) = resident {
                                entry.vacate();
                                stray = Some(vacant);
                            }
                            break 'prepare Err(detail::Scope::Prepare { id, error });
                        }
                    };
                    row.insert(Bound {
                        index: entry.node,
                        resident,
                        data,
                    });
                }
                Ok(())
            };
            if let Err(error) = result {
                pending.cancel(stray);
                return Err(detail::Streams::Receiver(error));
            }
            let total = capacity::Count::new(slots as u32);
            publish(pending, total, &mut state.peer_initiated, local, events)
        })
    }
}

fn prepare<'wire, 'frame, B: Recv, S: sources::Backing<B>>(
    target: &mut recv::Entry<B>,
    frames: impl Iterator<
        Item = Result<
            (usize, &'frame record::StreamRecord, sources::Payload<'wire>),
            detail::Stream,
        >,
    >,
    backing: &S,
    ranges: &Mask,
    reserve: record::Reserve,
    slots: &mut usize,
) -> Result<recv::Prepared<'wire, B>, detail::Stream> {
    let mut input = views::Input::new();
    for frame in frames {
        let (index, record, payload) = frame?;
        let data = backing
            .stream(payload)
            .map_err(|error| detail::Stream::Backing {
                frame: index,
                error,
            })?;
        input.try_push(ranges, record, data)?;
    }
    Ok(input.try_finish(target, reserve, slots)?)
}

impl<'id, B: Recv, V> Pending<'_, 'id, '_, B, V> {
    pub(super) fn cancel(self, stray: Option<scopes::Fresh<'id>>) {
        let mut table = self.table.cancel();
        if let Some(stray) = stray {
            table.remove(stray);
        }
        for bound in self.values {
            if let Entry::Vacant(resident) = bound.resident {
                table.remove(resident);
                slot::Occupied::new(self.storage, bound.index).vacate();
            }
        }
    }
}

const _: () =
    assert!(conn::MAX_FRAMES_PER_PACKET <= capacity::Count::MAX.get() / u16::MAX as usize);
