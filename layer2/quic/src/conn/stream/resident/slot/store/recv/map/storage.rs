use crate::conn::stream::resident::slot::store::recv::map::{Map, Node, Side, Tag, recycle, views};
use crate::conn::{
    self,
    stream::{
        event::queue::{self, readable},
        resident::slot::{
            self, plane,
            store::{self, recv},
        },
        state::resident::{scopes, table::Table},
    },
    wire::ingress::frames::record::{self, sources},
};
use crate::{
    errors::detail,
    stream::{Recv, RecvBuffer},
    wire::ranges::inserts,
};
use o3::{
    alloc::{self, BoxArrayExt},
    base::marker::ThreadBound,
    depot::{self, array::init::Guard, capacity},
    mem::slice::Ext as _,
};
use std::{mem, ops};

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
            block: Box::try_uninit()?,
            _bound: ThreadBound::NEW,
        })
    }

    pub(in crate::conn) fn receive<'wire, B: Recv, S: sources::Backing<B>>(
        &mut self,
        map: &mut Map<B>,
        table: &mut Table,
        records: &record::Records<'_, '_, '_, 'wire, '_, '_, '_, '_>,
        backing: &S,
        segs: &mut Vec<ops::Range<u64>>,
        parts: &mut Vec<inserts::Part>,
        events: &mut queue::Permit<'_>,
    ) -> Result<(), detail::Streams> {
        table.scope(|mut table| {
            let body = records.body();
            let Map {
                core,
                ranges: arena,
                ..
            } = map;
            let mut values = Guard::from_source(&mut self.block, records.source());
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
                    let (mut indices, rest) =
                        order.split_while(|index| records.receive_id(*index) == id);
                    order = rest;
                    let first = loop {
                        let Some((&index, rest)) = indices.split_first() else {
                            break None;
                        };
                        indices = rest;
                        if let Some(first) = records.get(index).stream() {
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
                                backing,
                                segs,
                                parts,
                            ) {
                                Ok(data) => data,
                                Err(error) => {
                                    break 'prepare Err(detail::Scope::Prepare { id, error });
                                }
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
                        scopes::Entry::Unavailable => {
                            break 'prepare Err(detail::Scope::Slot { id });
                        }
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
                .apply(data, &mut reserve);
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
        })
    }
}

fn prepare<'wire, 'slots, B: Recv, S: sources::Backing<B>>(
    target: views::Write<'_, '_, B>,
    index: capacity::Key<'slots, u8>,
    first: &record::StreamRecord,
    payload: sources::Payload<'wire>,
    indices: &[capacity::Key<'slots, u8>],
    records: &record::Records<'_, '_, 'slots, 'wire, '_, '_, '_, '_>,
    backing: &S,
    segs: &mut Vec<ops::Range<u64>>,
    parts: &mut Vec<inserts::Part>,
) -> Result<recv::Prepared<'wire, B>, detail::Stream> {
    let body = records.body();
    let mut input = views::Input::try_new(target, segs, parts)?;
    let mut indices = indices.iter();
    let mut next = (index, first, payload);
    'frames: loop {
        let (index, record, payload) = next;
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
        next = loop {
            let Some(&index) = indices.next() else {
                break 'frames;
            };
            if let Some(record) = records.get(index).stream() {
                let payload =
                    sources::Payload::try_new(body, record.data.clone(), record.payload.range())
                        .map_err(|error| detail::Stream::Backing {
                            frame: *index.as_inner() as usize,
                            error,
                        })?;
                break (index, record, payload);
            }
        };
    }
    Ok(input.try_finish()?)
}

fn cancel<'table, B: Recv>(
    core: &mut store::Pool<Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
    arena: &depot::raw::Arena<Node<B>, Tag>,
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
