use std::{mem, ops};

use o3::alloc::{self, BoxArrayExt};
use o3::base::marker::ThreadBound;

use o3::depot::{self, array::init::Guard, capacity};
use o3::mem::slice::Ext as _;

use crate::conn::stream::resident::slot::store::recv::{
    self,
    map::{self, recycle, views},
};
use crate::conn::stream::{
    event::queue::{self, readable},
    resident::slot::{self, plane, store},
    state::resident::scopes,
};
use crate::conn::wire::ingress::frames::{self, record, sources};
use crate::errors::detail;
use crate::{
    conn,
    stream::{self, Recv},
    wire::{frame, ranges::inserts},
};

enum Bound<'table, 'body, B: Recv> {
    Existing {
        index: slot::Index,
        resident: scopes::Lease<'table>,
        data: recv::Prepared<'body, B>,
    },
    Fresh {
        index: slot::Index,
        resident: scopes::Fresh<'table>,
        data: recv::Prepared<'body, B>,
    },
}

const WORDS: usize = {
    let owned = mem::size_of::<Bound<'_, '_, Vec<u8>>>();
    let adaptive = mem::size_of::<Bound<'_, '_, stream::RecvBuffer<'_, true>>>();
    let retained = mem::size_of::<Bound<'_, '_, stream::RecvBuffer<'_, false>>>();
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
    assert!(
        mem::size_of::<[usize; WORDS]>() == mem::size_of::<Bound<'_, '_, stream::RecvBuffer<'_>>>()
    );
};

impl Storage {
    pub(in crate::conn) fn try_new() -> Result<Self, alloc::Exhausted> {
        const {
            assert!(conn::MAX_FRAMES_PER_PACKET != 0);
        }
        Ok(Self {
            block: Box::try_uninit()?,
            _bound: ThreadBound::NEW,
        })
    }
}

pub(super) fn receive<'a, 'table, 'body, 'id, B: Recv, S: sources::Backing<B>>(
    owner: &'a mut map::Map<B>,
    mut table: scopes::Scope<'a, 'table>,
    storage: &'a mut Storage,
    records: &record::Records<'_, '_, '_, 'id, '_, '_, '_, '_>,
    body: frame::Body<'body, 'id>,
    backing: &S,
    segs: &mut Vec<ops::Range<u64>>,
    parts: &mut Vec<inserts::Part>,
    permit: &frames::CommitPermit<'id>,
    events: &mut queue::Permit<'_>,
) -> Result<(), detail::Streams> {
    let map::Map {
        core,
        ranges: arena,
        ..
    } = owner;
    let mut values = Guard::from_source(&mut storage.block, records.source());
    let mut slots = capacity::Count::EMPTY;
    let mut order = records.order();
    let mut prior = None;
    let result = 'prepare: {
        while let Some(row) = values.next_source() {
            let id = records.receive_id(*row.source());
            if prior == Some(id) {
                continue;
            }
            prior = Some(id);
            let (mut indices, rest) = order.split_while(|index| records.receive_id(*index) == id);
            order = rest;
            let first = loop {
                let Some((&index, rest)) = indices.split_first() else {
                    break None;
                };
                indices = rest;
                if let Some(first) = records.get(index).stored_stream() {
                    let payload = match sources::Payload::try_new(
                        body,
                        first.data.clone(),
                        first.payload.range(),
                    ) {
                        Ok(payload) => payload,
                        Err(error) => {
                            break 'prepare Err(detail::Scope::Prepare {
                                id,
                                error: detail::Stream::Backing {
                                    frame: *index.as_inner() as usize,
                                    error,
                                },
                            });
                        }
                    };
                    break Some((index, first, payload));
                }
            };
            let Some((index, first, payload)) = first else {
                continue;
            };
            let binding = match table.claim(first.key, id) {
                Ok(binding) => binding,
                Err(error) => break 'prepare Err(detail::Scope::Stale(error)),
            };
            let bound = match binding {
                scopes::Entry::Occupied {
                    lease: resident,
                    slot,
                } => {
                    let Some(mut entry) = core.storage.bind_at(slot) else {
                        break 'prepare Err(detail::Scope::Slot { id });
                    };
                    let actual = entry.id();
                    if actual != id {
                        break 'prepare Err(detail::Scope::Identity {
                            expected: id,
                            actual,
                        });
                    }
                    let data = match prepare(
                        views::Write {
                            entry: entry.get_mut(),
                            arena,
                        },
                        index,
                        first,
                        payload,
                        indices,
                        records,
                        body,
                        backing,
                        segs,
                        parts,
                    ) {
                        Ok(data) => data,
                        Err(error) => break 'prepare Err(detail::Scope::Prepare { id, error }),
                    };
                    slots = capacity::Count::new(slots.raw() + data.slots().raw());
                    Bound::Existing {
                        index: entry.node,
                        resident,
                        data,
                    }
                }
                scopes::Entry::Vacant(resident) => {
                    let Some(mut entry) = core.storage.insert(id, ()) else {
                        resident.release();
                        break 'prepare Err(detail::Scope::Full { id });
                    };
                    let data = match prepare(
                        views::Write {
                            entry: entry.get_mut(),
                            arena,
                        },
                        index,
                        first,
                        payload,
                        indices,
                        records,
                        body,
                        backing,
                        segs,
                        parts,
                    ) {
                        Ok(data) => data,
                        Err(error) => {
                            entry.retire(&mut core.plane, recycle::Fresh::new(arena));
                            resident.release();
                            break 'prepare Err(detail::Scope::Prepare { id, error });
                        }
                    };
                    slots = capacity::Count::new(slots.raw() + data.slots().raw());
                    let resident = resident.bind(entry.handle());
                    Bound::Fresh {
                        index: entry.node,
                        resident,
                        data,
                    }
                }
                scopes::Entry::Unavailable => break 'prepare Err(detail::Scope::Slot { id }),
            };
            row.insert(bound);
        }
        Ok(())
    };
    let values = values.finish();
    if let Err(error) = result {
        cancel(core, arena, table, values);
        return Err(detail::Streams::Receiver(error));
    }
    let mut reserve = match arena.try_reserve(slots) {
        Ok(reserve) => reserve,
        Err(error) => {
            cancel(core, arena, table, values);
            return Err(detail::Streams::Slots(error));
        }
    };
    let mut table = table.commit();
    for bound in values {
        let (index, resident, data) = match bound {
            Bound::Existing {
                index,
                resident,
                data,
            } => (index, resident, data),
            Bound::Fresh {
                index,
                resident,
                data,
            } => (index, resident.commit(), data),
        };
        // SAFETY: this private bound was issued by the same original pool;
        // no slot can be retired before publication consumes the whole batch.
        let node = unsafe { core.storage.nodes.get_unchecked_mut(index.get()) };
        let readable = data.readable;
        views::Write {
            entry: &mut node.value,
            arena,
        }
        .apply(permit, data, &mut reserve);
        if readable {
            let key = resident.local().key();
            let hold = table.hold(&resident);
            if matches!(
                events.push_read(hold, key, &mut node.auxiliary, node.id),
                queue::Push::Rollback
            ) {
                table.refund(&resident);
            }
        }
    }
    Ok(())
}

fn prepare<'body, 'slots, 'id, B: Recv, S: sources::Backing<B>>(
    target: views::Write<'_, '_, B>,
    index: record::Index<'slots>,
    first: &record::StreamRecord,
    payload: sources::Payload<'body>,
    indices: &[record::Index<'slots>],
    records: &record::Records<'_, '_, 'slots, 'id, '_, '_, '_, '_>,
    body: frame::Body<'body, 'id>,
    backing: &S,
    segs: &mut Vec<ops::Range<u64>>,
    parts: &mut Vec<inserts::Part>,
) -> Result<recv::Prepared<'body, B>, detail::Stream> {
    let mut input = views::Input::try_new(target, segs, parts)?;
    let data = backing
        .stream(payload)
        .map_err(|error| detail::Stream::Backing {
            frame: *index.as_inner() as usize,
            error,
        })?;
    input.try_push(first.offset, first.payload.record(), data, first.boundary)?;
    for &index in indices {
        let Some(record) = records.get(index).stored_stream() else {
            continue;
        };
        let payload = sources::Payload::try_new(body, record.data.clone(), record.payload.range())
            .map_err(|error| detail::Stream::Backing {
                frame: *index.as_inner() as usize,
                error,
            })?;
        let data = backing
            .stream(payload)
            .map_err(|error| detail::Stream::Backing {
                frame: *index.as_inner() as usize,
                error,
            })?;
        input.try_push(
            record.offset,
            record.payload.record(),
            data,
            record.boundary,
        )?;
    }
    Ok(input.try_finish()?)
}

fn cancel<'table, B: Recv>(
    core: &mut store::Pool<map::Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
    arena: &depot::raw::Arena<map::Node<B>, map::Tag>,
    mut table: scopes::Scope<'_, 'table>,
    values: Guard<'_, Bound<'table, '_, B>, { conn::MAX_FRAMES_PER_PACKET }>,
) {
    for bound in values.as_slice() {
        if let Bound::Fresh { resident, .. } = bound {
            table.clear(resident);
        }
    }
    let mut table = table.cancel();
    for bound in values {
        if let Bound::Fresh {
            index, resident, ..
        } = bound
        {
            table.remove(resident);
            slot::Occupied::new(&mut core.storage, index)
                .retire(&mut core.plane, recycle::Fresh::new(arena));
        }
    }
}

const _: () =
    assert!(conn::MAX_FRAMES_PER_PACKET <= capacity::Count::MAX.get() / crate::wire::ranges::MAX);
