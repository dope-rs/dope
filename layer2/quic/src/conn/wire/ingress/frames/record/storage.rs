use o3::{
    alloc,
    depot::{array::init, capacity},
};
use std::mem;

use super::crypto as chunks;
use crate::conn;
use crate::conn::stream::resident;
use crate::wire::stream;

use crate::conn::wire::ingress::frames::record::{FrameRecord, Kind};

pub(in crate::conn) type Rows<'a, 'slots, 'wire> =
    init::Prefix<'a, 'slots, FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>;
pub(in crate::conn) type Indices<'a, 'scope, I> =
    init::Prefix<'a, 'scope, I, { conn::MAX_FRAMES_PER_PACKET }>;

pub(in crate::conn) type Index<'slots> = capacity::Key<'slots, u8>;

/// These backing arrays contain no live packet values outside their scopes.
pub(in crate::conn) struct Storage {
    frames: Box<[mem::MaybeUninit<FrameRecord<'static>>; conn::MAX_FRAMES_PER_PACKET]>,
    receives: [mem::MaybeUninit<Index<'static>>; conn::MAX_FRAMES_PER_PACKET],
    sends: [mem::MaybeUninit<Index<'static>>; conn::MAX_FRAMES_PER_PACKET],
}

pub(in crate::conn) struct Records<'a, 'f, 'slots, 'wire, 'r, 'recv, 's, 'send> {
    body: &'wire [u8],
    pub(super) frames: &'a mut Rows<'f, 'slots, 'wire>,
    pub(super) receives: &'a mut Indices<'r, 'recv, Index<'slots>>,
    pub(super) sends: &'a mut Indices<'s, 'send, Index<'slots>>,
}

impl Storage {
    pub(in crate::conn) fn try_new() -> Result<Self, alloc::Error> {
        use o3::alloc::BoxArrayExt as _;
        Ok(Self {
            frames: Box::try_uninit()?,
            receives: [const { mem::MaybeUninit::uninit() }; conn::MAX_FRAMES_PER_PACKET],
            sends: [const { mem::MaybeUninit::uninit() }; conn::MAX_FRAMES_PER_PACKET],
        })
    }

    pub(super) fn with<'wire, R>(
        &mut self,
        body: &'wire [u8],
        run: impl for<'slots, 'recv, 'send> FnOnce(
            Records<'_, '_, 'slots, 'wire, '_, 'recv, '_, 'send>,
        ) -> R,
    ) -> R {
        init::Prefix::<FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>::with(
            &mut self.frames,
            |frames| {
                init::Prefix::<Index<'_>, { conn::MAX_FRAMES_PER_PACKET }>::with(
                    &mut self.receives,
                    |receives| {
                        init::Prefix::<Index<'_>, { conn::MAX_FRAMES_PER_PACKET }>::with(
                            &mut self.sends,
                            |sends| {
                                run(Records {
                                    body,
                                    frames,
                                    receives,
                                    sends,
                                })
                            },
                        )
                    },
                )
            },
        )
    }
}

pub(in crate::conn) struct Group<'a, 'f, 'slots, 'wire> {
    pub(super) id: stream::Id,
    pub(super) indices: &'a [Index<'slots>],
    pub(super) frames: &'a mut Rows<'f, 'slots, 'wire>,
}

impl<'a, 'f, 'slots, 'wire> Group<'a, 'f, 'slots, 'wire> {
    pub(in crate::conn) fn id(&self) -> stream::Id {
        self.id
    }
    pub(in crate::conn) fn has_reset(&self) -> bool {
        self.indices
            .iter()
            .any(|index| matches!(self.frames.get(*index).kind, Kind::Reset(_)))
    }
    pub(in crate::conn) fn has_stored_stream(&self) -> bool {
        self.indices
            .iter()
            .any(|index| self.frames.get(*index).stored_stream().is_some())
    }
    pub(super) fn next(&mut self) -> Option<(Index<'slots>, &mut Kind<'wire>)> {
        let (&index, rest) = self.indices.split_first()?;
        self.indices = rest;
        Some((index, &mut self.frames.get_mut(index).kind))
    }
}

pub(super) struct SendGroup<'a, 'f, 'slots, 'wire, 'r> {
    pub(super) id: stream::Id,
    pub(super) indices: &'a [Index<'slots>],
    pub(super) frames: &'a mut Rows<'f, 'slots, 'wire>,
    pub(super) receives: &'a mut &'r [Index<'slots>],
}

impl<'wire> SendGroup<'_, '_, '_, 'wire, '_> {
    pub(super) fn has_stop(&self) -> bool {
        self.indices
            .iter()
            .any(|index| matches!(self.frames.get(*index).kind, Kind::Stop(_)))
    }
    pub(super) fn admit_stops(&mut self, key: Option<resident::Key>) {
        for index in self.indices {
            if let Kind::Stop(record) = &mut self.frames.get_mut(*index).kind {
                record.key = key;
                record.admitted = true;
            }
        }
    }
    pub(super) fn receive(&mut self) -> Option<&FrameRecord<'wire>> {
        while let Some((index, rest)) = self.receives.split_first() {
            if self.frames.get(*index).id.get() >= self.id.get() {
                break;
            }
            *self.receives = rest;
        }
        self.receives
            .iter()
            .map(|index| self.frames.get(*index))
            .take_while(|record| record.id == self.id)
            .find(|record| record.is_receive_stream())
    }
}

impl<'a, 'f, 'slots, 'wire, 'r, 'recv, 's, 'send>
    Records<'a, 'f, 'slots, 'wire, 'r, 'recv, 's, 'send>
{
    pub(in crate::conn::wire::ingress::frames) fn sort(&mut self) {
        sort(self.receives, self.frames);
        sort(self.sends, self.frames);
    }

    pub(super) fn as_slice(&self) -> &[FrameRecord<'wire>] {
        self.frames.as_slice()
    }
    pub(in crate::conn) fn get(&self, index: Index<'slots>) -> &FrameRecord<'wire> {
        self.frames.get(index)
    }
    pub(in crate::conn) fn order(&self) -> &[Index<'slots>] {
        self.receives.as_slice()
    }
    pub(in crate::conn) fn receive_id(&self, index: Index<'slots>) -> stream::Id {
        self.frames.get(index).id
    }
    pub(in crate::conn) fn source(&self) -> &Indices<'r, 'recv, Index<'slots>> {
        self.receives
    }

    pub(in crate::conn) fn body(&self) -> &'wire [u8] {
        self.body
    }

    pub(super) fn try_crypto<'crypto>(
        &mut self,
        spaces: &'crypto mut chunks::Spaces,
        epoch: conn::Epoch,
        scratch: &mut chunks::Scratch,
    ) -> Result<chunks::Cursor<'crypto>, chunks::Failure> {
        spaces.prepare(
            epoch,
            self.frames
                .as_mut_slice()
                .iter_mut()
                .filter_map(|record| match &mut record.kind {
                    Kind::Crypto(record) => {
                        Some((record.offset.get(), record.data.clone(), &mut record.step))
                    }
                    _ => None,
                }),
            self.body,
            scratch,
        )
    }
}

fn sort<'slots, 'wire>(
    indices: &mut Indices<'_, '_, Index<'slots>>,
    frames: &Rows<'_, 'slots, 'wire>,
) {
    let extent = indices.extent();
    let values = indices.as_mut_slice();
    let [first, _, ..] = &*values else {
        return;
    };
    let first = *first;
    if values.is_sorted_by_key(|value| frames.get(*value).id.get()) {
        return;
    }
    let mut scratch = [first; conn::MAX_FRAMES_PER_PACKET];
    let scratch = extent.prefix_mut(&mut scratch);
    for pass in 0..8 {
        let shift = pass * 8;
        let (source, target): (&[_], &mut [_]) = if pass & 1 == 0 {
            (&*values, &mut *scratch)
        } else {
            (&*scratch, &mut *values)
        };
        let mut slots = [0_u16; 256];
        for &value in source {
            let bucket = ((frames.get(value).id.get() >> shift) & 0xff) as usize;
            slots[bucket] += 1;
        }
        let mut start = 0_u16;
        for slot in &mut slots {
            let count = *slot;
            *slot = start;
            start += count;
        }
        for &value in source {
            let bucket = ((frames.get(value).id.get() >> shift) & 0xff) as usize;
            let slot = slots[bucket] as usize;
            // SAFETY: this immutable row prefix supplies both passes' same
            // identities. Prefix sums partition source.len() destinations;
            // each bucket advances once per counted member. The target has
            // the same admitted extent, at most MAX_FRAMES_PER_PACKET.
            *unsafe { target.get_unchecked_mut(slot) } = value;
            slots[bucket] += 1;
        }
    }
}

const _: () = assert!(mem::size_of::<Index<'_>>() == 1);
const _: () = assert!(conn::MAX_FRAMES_PER_PACKET <= u8::MAX as usize + 1);
