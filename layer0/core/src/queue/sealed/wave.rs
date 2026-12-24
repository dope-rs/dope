use crate::queue::{
    self,
    sealed::{self, groups::vector, rows},
};
use dope_sys::ring;
use o3::data::bytes;
use std::{marker, mem, ptr};

const HEAD: usize = size_of::<u128>();
const FULL: u32 = 128 << 10;

/// a send that never waits for the peer
pub enum Now {}

/// answers laid side by side and sent without waiting
pub struct Wave<'d, F, L> {
    side: Side<'d, F, L>,
    back: Side<'d, F, L>,
    made: u32,
    told: u32,
    /// below it one more answer fits and nothing has to be handed over first
    open: u32,
    last: u32,
    rows: queue::Loans<'d, F, Load<L>, Blanks<L>>,
}

/// aligned so that a swap moves two words at a time
#[repr(align(16))]
struct Side<'d, F, L> {
    bytes: &'d mut [u8],
    end: u32,
    mark: u32,
    until: u32,
    loads: Vec<queue::Loan<'d, F, Load<L>>>,
    used: usize,
}

/// what goes out in one send
pub struct Load<L> {
    vector: vector::Vector<2>,
    body: Option<bytes::Rest<L>>,
}

struct Blanks<L>(marker::PhantomData<L>);

/// room for one more answer
#[must_use]
pub struct Berth<'a, 'd, F, L> {
    wave: &'a mut Wave<'d, F, L>,
    /// where the answer starts, right after its head
    place: ptr::NonNull<u8>,
    /// how many bytes are written
    end: u32,
}

/// room for one more answer and a body sent from its own memory
#[must_use]
pub struct Hold<'a, 'd, F, L>(Berth<'a, 'd, F, L>);

/// a send that was cut short, and where the rest lies
#[must_use]
pub struct Short<'q, F, L> {
    pub sent: u32,
    place: u32,
    len: u32,
    load: u32,
    wave: marker::PhantomData<(&'q mut (), F, L)>,
}

impl rows::Kind for Now {
    const OP: u8 = rows::Row::TWIN | ring::raw::SEND;
    type Args<'a> = &'a [u8];
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, ring::Transfer>;

    fn entry(bytes: &[u8], slot: queue::Slot<'_>) -> ring::raw::Entry {
        whole(queue::Send::entry(bytes, slot))
    }

    fn reply(row: rows::Row) -> Self::Reply {
        use libc::EAGAIN;
        if row.0.value == -EAGAIN {
            Ok(0)
        } else {
            queue::Send::reply(row)
        }
    }
}

pub(super) const fn whole(mut entry: ring::raw::Entry) -> ring::raw::Entry {
    use dope_sys::ring::raw::SILENT;
    use libc::{MSG_DONTWAIT, MSG_EOR, MSG_WAITALL};
    entry.flags |= SILENT;
    // without EOR a waiting segment is filled up beyond the bound of the socket
    entry.options |= (MSG_DONTWAIT | MSG_EOR | MSG_WAITALL).cast_unsigned();
    entry
}

impl<L> Iterator for Blanks<L> {
    type Item = Load<L>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(Load {
            vector: vector::Vector::BLANK,
            body: None,
        })
    }
}

impl<F, L> Side<'_, F, L> {
    fn head(&self, at: usize) -> [u32; 3] {
        let mut head = [0; HEAD];
        head.copy_from_slice(&self.bytes[at..at + HEAD]);
        let head = u128::from_ne_bytes(head);
        [head, head >> 32, head >> 64].map(|word| word as u32)
    }

    fn renew(&mut self, read: u32) {
        if self.end != 0 {
            if read.wrapping_sub(self.until).cast_signed() < 0 {
                return;
            }
            for load in &mut self.loads[..self.used] {
                load.body = None;
            }
            self.used = 0;
            self.end = 0;
        }
        self.until = read;
    }
}

impl Wave<'_, (), ()> {
    pub const fn size(most: usize) -> usize {
        (HEAD + most).next_multiple_of(HEAD)
    }
}

impl<'d, F: queue::Size, L: AsRef<[u8]>> Wave<'d, F, L> {
    const LAST: usize = {
        assert!(F::SIZE <= u32::MAX as usize - HEAD);
        HEAD + F::SIZE
    };

    pub fn new(
        lease: queue::Lease<'d, F>,
        bytes: &'d mut [u8],
        rows: &'d mut [mem::MaybeUninit<Load<L>>],
    ) -> Self {
        let half = bytes.len() / 2;
        if half < Self::LAST || half > i32::MAX as usize {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("answers of {} in {half}", F::SIZE));
        }
        let count = rows.len();
        let (first, second) = bytes.split_at_mut(half);
        let (_, rows) = lease.lane(rows, Blanks(marker::PhantomData));
        let [side, back] = [(first, 0), (second, 1)].map(|(bytes, mark)| Side {
            bytes,
            end: 0,
            mark,
            until: 0,
            loads: Vec::with_capacity(count),
            used: 0,
        });
        let mut wave = Self {
            side,
            back,
            made: 0,
            told: 0,
            open: 0,
            last: (half - Self::LAST) as u32,
            rows,
        };
        wave.reopen();
        wave
    }

    fn reopen(&mut self) {
        self.told = self.side.end;
        self.open = (self.told + FULL).min(self.last + 1);
    }

    pub const fn is_full(&self) -> bool {
        self.side.end >= self.open && self.side.end != self.told
    }

    pub const fn is_ready(&self) -> bool {
        self.side.end <= self.last
    }

    /// a berth, if nothing has to be handed over first
    #[inline(always)]
    pub const fn free(&mut self) -> Option<Berth<'_, 'd, F, L>> {
        if self.side.end < self.open {
            Some(self.next())
        } else {
            None
        }
    }

    #[inline]
    pub fn berth(&mut self) -> Option<Berth<'_, 'd, F, L>> {
        if self.is_ready() {
            Some(self.next())
        } else {
            None
        }
    }

    #[inline(always)]
    const fn next(&mut self) -> Berth<'_, 'd, F, L> {
        let at = self.side.end as usize + HEAD;
        // SAFETY: the callers check that a head and an answer fit behind the end
        let place = unsafe { ptr::NonNull::new_unchecked(self.side.bytes.as_mut_ptr().add(at)) };
        Berth {
            wave: self,
            place,
            end: 0,
        }
    }

    fn at(&mut self, place: u32) -> (&mut Side<'d, F, L>, usize) {
        let side = if place & 1 == self.side.mark {
            &mut self.side
        } else {
            &mut self.back
        };
        (side, (place & !1) as usize)
    }

    pub fn land<'q>(
        &mut self,
        receipt: queue::Receipt<'q, 'd, F, Now>,
    ) -> (
        u32,
        Result<Short<'q, F, L>, ring::Transfer>,
        queue::Opened<'q>,
    ) {
        use rows::Kind;
        let place = receipt.row.note();
        let (side, at) = self.at(place);
        let [note, len, load] = side.head(at);
        let short = Now::reply(receipt.row).map(|sent| Short {
            sent,
            place,
            len,
            load,
            wave: marker::PhantomData,
        });
        (note, short, receipt.opened)
    }

    /// what a send left over
    pub fn rest(&mut self, short: Short<'_, F, L>) -> (&[u8], Option<bytes::Rest<L>>) {
        let (side, at) = self.at(short.place);
        let (count, len) = (short.sent as usize, short.len as usize);
        let rest = &side.bytes[at + HEAD..][..len][count.min(len)..];
        let mut load = match short.load.checked_sub(1) {
            Some(index) => side.loads[index as usize].body.take(),
            None => None,
        };
        if let Some(load) = &mut load {
            load.take(count.saturating_sub(len));
        }
        (rest, load)
    }

    pub fn handed(&mut self, handed: &queue::Handed<'_, 'd>) {
        if handed.made != self.made {
            self.made = handed.made;
            if self.side.end != 0 {
                self.side.until = handed.made;
            }
        }
        self.side.renew(handed.read);
        self.back.renew(handed.read);
        if self.side.end != 0 && self.back.end == 0 {
            use std::mem::swap;
            swap(&mut self.side, &mut self.back);
        }
        self.reopen();
    }
}

/// the bytes written so far
impl<F: queue::Size, L> AsRef<[u8]> for Berth<'_, '_, F, L> {
    fn as_ref(&self) -> &[u8] {
        let side = &self.wave.side;
        &side.bytes[side.end as usize + HEAD..][..self.end as usize]
    }
}

impl<F: queue::Size, L> Berth<'_, '_, F, L> {
    pub const fn is_blank(&self) -> bool {
        self.end == 0
    }

    #[inline]
    pub const fn space(&mut self) -> queue::Space<'_> {
        queue::Space {
            place: self.place,
            size: F::SIZE as u32,
            end: &mut self.end,
        }
    }

    /// the same, no longer than `MOST`
    #[inline]
    pub const fn front<const MOST: usize>(&mut self) -> queue::Space<'_> {
        let mut space = self.space();
        if MOST < F::SIZE {
            space.size = MOST as u32;
        }
        space
    }

    #[inline]
    fn leave(&mut self, note: u32, load: u32) -> (*const [u8], u64) {
        use rows::Kind;
        use std::ptr::slice_from_raw_parts;
        let end = self.end;
        let word = u128::from(note) | u128::from(end) << 32 | u128::from(load) << 64;
        // SAFETY: the head right before its place belongs to this berth
        unsafe { self.place.sub(HEAD).cast().write(word.to_ne_bytes()) }
        let answer = slice_from_raw_parts(self.place.as_ptr(), end as usize);
        let side = &mut self.wave.side;
        let place = side.end;
        side.end = (place + HEAD as u32 + end).next_multiple_of(HEAD as u32);
        (answer, rows::word::<F>(Now::OP, (place | side.mark).into()))
    }
}

impl<'a, 'd, F: queue::Size, L: AsRef<[u8]>> Berth<'a, 'd, F, L> {
    #[inline(always)]
    pub fn send<'q, C: queue::More>(
        mut self,
        note: u32,
        slots: queue::Slots<'q, 'd, C>,
        slot: queue::Slot<'d>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        let (answer, word) = self.leave(note, 0);
        // SAFETY: this side keeps the answer fixed until the kernel has taken it
        let ask = sealed::slots::Ask::new(unsafe { &*answer }, slot);
        slots.push::<Now, false>(ask, word).1
    }

    pub fn hold(self) -> Result<Hold<'a, 'd, F, L>, Self> {
        let Wave { side, rows, .. } = &mut *self.wave;
        if side.used >= side.loads.len() {
            let Some(row) = rows.next() else {
                return Err(self);
            };
            side.loads.push(row);
        }
        Ok(Hold(self))
    }
}

impl<'d, F: queue::Size, L: AsRef<[u8]>> Hold<'_, 'd, F, L> {
    pub fn send<'q, C: queue::More>(
        self,
        note: u32,
        load: bytes::Rest<L>,
        slots: queue::Slots<'q, 'd, C>,
        slot: queue::Slot<'d>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        let (ask, word, _) = self.lay::<false>(note, load, 0, slot);
        slots.push::<Now, false>(ask, word).1
    }

    /// no more than the first `most` bytes go; a cut one comes back as a short one, whose rest is still to be sent
    pub fn piece<'q, C: queue::More>(
        self,
        note: u32,
        load: bytes::Rest<L>,
        most: usize,
        slots: queue::Slots<'q, 'd, C>,
        slot: queue::Slot<'d>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        let (ask, word, is_cut) = self.lay::<true>(note, load, most, slot);
        let ask = if is_cut { ask.told() } else { ask };
        slots.push::<Now, false>(ask, word).1
    }

    #[inline(always)]
    fn lay<const CUT: bool>(
        self,
        note: u32,
        load: bytes::Rest<L>,
        most: usize,
        slot: queue::Slot<'d>,
    ) -> (sealed::slots::Ask<'d, Now>, u64, bool) {
        let Self(mut berth) = self;
        let index = berth.wave.side.used;
        let (answer, word) = berth.leave(note, index as u32 + 1);
        let side = &mut berth.wave.side;
        side.used += 1;
        let Load { vector, body } = &mut *side.loads[index];
        let body = body.insert(load);
        let mut rest = body.as_ref();
        let room = most.saturating_sub(answer.len());
        let is_cut = CUT && room < rest.len();
        if is_cut {
            rest = &rest[..room];
        }
        let parts: [*const [u8]; 2] = [answer, rest];
        let head = &raw const *vector.fill(parts.into_iter());
        // SAFETY: this side keeps the header, its vectors and the load fixed until the kernel has taken them
        let ask = sealed::slots::Ask::haul(unsafe { &*head }, slot);
        (ask, word, is_cut)
    }
}

const _: () = {
    assert!(size_of::<Load<&[u8]>>() <= 128);
    assert!(size_of::<Berth<'_, '_, (), ()>>() == 24);
};
