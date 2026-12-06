use crate::conn::stream::resident::slot::store::recv::map::{
    self, Map, Node, Side, Tag, recycle, views,
};
use crate::conn::{
    self,
    stream::{
        event::queue::{self, readable},
        resident::slot::{
            self, plane,
            store::{self, recv},
        },
        state::{State, resident::scopes},
    },
    wire::ingress::frames::record::{self, sources},
};
use crate::{
    errors::detail,
    stream::{Recv, RecvBuffer},
    wire::ranges::inserts,
};
use o3::depot::map::Entry;
use o3::{
    alloc::{self, BoxArrayExt},
    base::marker::ThreadBound,
    depot::{self, array::init::Guard, capacity},
    mem::slice::Ext as _,
};
use std::{iter::once, mem, ops};

pub(super) struct Bound<'table, 'body, B: Recv> {
    pub(super) index: slot::Index,
    pub(super) resident: Entry<scopes::Lease<'table>, scopes::Fresh<'table>>,
    pub(super) data: recv::Prepared<'body, B>,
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
        state: &mut State<'_, B>,
        records: &record::Records<'_, '_, '_, 'wire, '_, '_, '_, '_>,
        backing: &S,
        segs: &mut Vec<ops::Range<u64>>,
        parts: &mut Vec<inserts::Part>,
        events: &mut queue::Permit<'_>,
    ) -> Result<(), detail::Streams> {
        let map = &mut state.receive.map;
        state.resident.scope(|mut table| {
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
                    let (indices, rest) =
                        order.split_while(|index| records.receive_id(*index) == id);
                    order = rest;
                    let mut frames = indices.iter().filter_map(|&index| {
                        let stream = records.get(index).stream()?;
                        let frame = *index.as_inner() as usize;
                        Some(
                            sources::Payload::try_new(
                                body,
                                stream.data.clone(),
                                stream.payload.range(),
                            )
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
                    let binding = match table.claim(first.1.key, id) {
                        Ok(binding) => binding,
                        Err(error) => break 'prepare Err(detail::Scope::Stale(error)),
                    };
                    let (mut entry, claim) = match binding {
                        scopes::Entry::Occupied { lease, slot } => {
                            let Some(entry) = core.storage.bind_at(slot) else {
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
                            let Some(entry) = slot::raw::insert(&mut core.storage, id, ()) else {
                                vacant.release();
                                break 'prepare Err(detail::Scope::Full { id });
                            };
                            (entry, Entry::Vacant(vacant))
                        }
                        scopes::Entry::Unavailable => {
                            break 'prepare Err(detail::Scope::Slot { id });
                        }
                    };
                    let data = match prepare(
                        views::Write {
                            entry: entry.get_mut(),
                            arena,
                        },
                        once(Ok(first)).chain(frames),
                        backing,
                        segs,
                        parts,
                    ) {
                        Ok(data) => data,
                        Err(error) => {
                            if let Entry::Vacant(vacant) = claim {
                                entry.retire(&mut core.plane, recycle::Fresh::new(arena));
                                vacant.release();
                            }
                            break 'prepare Err(detail::Scope::Prepare { id, error });
                        }
                    };
                    slots = capacity::Count::new(slots.raw() + data.slots().raw());
                    let resident = match claim {
                        Entry::Occupied(lease) => Entry::Occupied(lease),
                        Entry::Vacant(vacant) => Entry::Vacant(vacant.bind(entry.handle())),
                    };
                    row.insert(Bound {
                        index: entry.node,
                        resident,
                        data,
                    });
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
                map::raw::publish(
                    bound,
                    &mut core.storage,
                    arena,
                    &mut reserve,
                    &mut table,
                    events,
                );
            }
            Ok(())
        })
    }
}

fn prepare<'wire, 'frame, B: Recv, S: sources::Backing<B>>(
    target: views::Write<'_, '_, B>,
    frames: impl Iterator<
        Item = Result<
            (usize, &'frame record::StreamRecord, sources::Payload<'wire>),
            detail::Stream,
        >,
    >,
    backing: &S,
    segs: &mut Vec<ops::Range<u64>>,
    parts: &mut Vec<inserts::Part>,
) -> Result<recv::Prepared<'wire, B>, detail::Stream> {
    let mut input = views::Input::try_new(target, segs, parts)?;
    for frame in frames {
        let (index, record, payload) = frame?;
        let data = backing
            .stream(payload)
            .map_err(|error| detail::Stream::Backing {
                frame: index,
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
    core: &mut store::Pool<Side, recv::Entry<B>, Option<readable::Handle>, plane::HeadOnly>,
    arena: &depot::raw::Arena<Node<B>, Tag>,
    mut table: scopes::Scope<'_, 'table>,
    values: Guard<'_, Bound<'table, '_, B>, { conn::MAX_FRAMES_PER_PACKET }>,
) {
    for bound in values.as_slice() {
        if let Entry::Vacant(resident) = &bound.resident {
            table.clear(resident);
        }
    }
    let mut table = table.cancel();
    for bound in values {
        if let Entry::Vacant(resident) = bound.resident {
            table.remove(resident);
            slot::Occupied::new(&mut core.storage, bound.index)
                .retire(&mut core.plane, recycle::Fresh::new(arena));
        }
    }
}

const _: () =
    assert!(conn::MAX_FRAMES_PER_PACKET <= capacity::Count::MAX.get() / crate::wire::ranges::MAX);
