use crate::queue::{
    self,
    sealed::{pages::table, rows},
};
use dope_sys::{kernel, ring};
use std::{marker, ptr};

/// a receive into any free window
pub enum Pick {}

impl rows::Kind for Pick {
    const OP: u8 = rows::Row::TWIN | ring::raw::RECV;
    type Args<'a> = (u8, u32, Next, bool);
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, ring::Inbound>;

    fn entry(
        (group, most, next, stays): Self::Args<'_>,
        slot: queue::Slot<'_>,
    ) -> ring::raw::Entry {
        use dope_sys::ring::raw::SELECT;
        let mut entry = slot.entry(ring::raw::RECV);
        entry.flags |= SELECT;
        entry.group = group.into();
        if let Next::Wait = next {
            use dope_sys::ring::raw::FIRST;
            entry.priority = FIRST;
        }
        if stays {
            use dope_sys::ring::raw::MANY;
            entry.priority |= MANY;
            entry.index = most;
        } else {
            entry.length = most;
        }
        entry
    }

    fn reply(row: rows::Row) -> Self::Reply {
        row.0.count().map_err(ring::Inbound::from)
    }
}

/// windows of which the kernel picks one per receive
pub struct Basin<'d, F, const N: usize> {
    base: ptr::NonNull<u8>,
    table: table::Table<'d, N>,
    stays: bool,
    field: marker::PhantomData<(queue::Lease<'d, F>, &'d mut [u8])>,
}

/// received bytes in a window, which `Basin::give` hands back; a dropped one is lost
#[must_use]
pub struct Window<'d, F> {
    first: ptr::NonNull<u8>,
    /// bytes copied in front of it by `behind`
    front: u32,
    count: u32,
    id: u16,
    field: marker::PhantomData<(queue::Lease<'d, F>, &'d mut [u8])>,
}

/// how the next receive of a connection begins
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Next {
    /// reads at once
    Now,
    /// waits for bytes first
    Wait,
}

/// what one receive brought
pub struct Came<'d, F> {
    pub window: Window<'d, F>,
    /// the receive stays armed
    pub stays: bool,
}

impl<F> Came<'_, F> {
    /// the bytes of this receive
    pub const fn count(&self) -> u32 {
        self.window.count
    }
}

impl<F: queue::Size> Came<'_, F> {
    /// `None` while the receive stays armed
    pub const fn next(&self) -> Option<Next> {
        if self.stays {
            None
        } else if self.window.count as usize == F::SIZE {
            Some(Next::Now)
        } else {
            Some(Next::Wait)
        }
    }
}

/// how a receive ended
pub enum Picked<'d, F> {
    Came(Came<'d, F>),
    Over(Result<(), ring::Inbound>),
}

impl Basin<'_, (), 0> {
    pub const fn size(most: usize) -> usize {
        2 * most
    }
}

impl<'d, F: queue::Size, const N: usize> Basin<'d, F, N> {
    const STEP: usize = {
        assert!(N.is_power_of_two() && F::SIZE != 0 && F::SIZE <= u32::MAX as usize / 2);
        Basin::<(), 0>::size(F::SIZE)
    };

    pub fn open<K: ring::raw::Kernel>(
        _: queue::Lease<'d, F>,
        bytes: &'d mut [u8],
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<Self, kernel::Error> {
        if bytes.len() < N * Self::STEP {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("{} bytes for {N} windows", bytes.len()));
        }
        let mut basin = Self {
            base: ptr::NonNull::from(bytes).cast(),
            table: table::Table::open(ring, F::ID)?,
            stays: true,
            field: marker::PhantomData,
        };
        for id in 0..N {
            basin.put(id as u16);
        }
        Ok(basin)
    }

    const fn at(&self, id: u16) -> ptr::NonNull<u8> {
        // SAFETY: the masked number names one of the N windows
        unsafe {
            self.base
                .add((id as usize & (N - 1)) * Self::STEP + F::SIZE)
        }
    }

    fn put(&mut self, id: u16) {
        self.give(Window {
            first: self.at(id),
            front: 0,
            count: 0,
            id,
            field: marker::PhantomData,
        });
    }

    pub fn give(&mut self, window: Window<'d, F>) {
        let mut bytes = ptr::NonNull::slice_from_raw_parts(window.first, F::SIZE);
        // SAFETY: the consumed window owned its whole initialized receive area
        self.table.put(unsafe { bytes.as_mut() }, window.id);
    }

    /// the kernel may use what has come back, until `most` windows lie with it
    pub fn publish(&mut self, most: u32) {
        self.lay(most);
        self.table.publish();
    }

    /// the same, told at the next `publish`
    pub const fn lay(&mut self, most: u32) {
        self.table.lay(most);
    }

    /// how many windows lie with the kernel, those told next among them
    pub const fn out(&self) -> u32 {
        self.table.out()
    }

    pub const fn once(&mut self) {
        self.stays = false;
    }

    pub fn pick<'q, C: queue::More>(
        &self,
        slots: queue::Slots<'q, 'd, C>,
        slot: queue::Slot<'d>,
        note: u32,
        next: Next,
        most: u32,
    ) -> (queue::Flight<Pick>, queue::Slots<'q, 'd, C::Less>) {
        use crate::queue::sealed::{rows::Kind, slots::Ask};
        let ask = Ask::new((F::ID, most, next, self.stays), slot);
        let word = rows::word::<F>(Pick::OP, note.into());
        slots.push::<Pick, false>(ask, word)
    }

    #[inline]
    pub fn land<'q>(
        &mut self,
        receipt: queue::Receipt<'q, 'd, F, Pick>,
    ) -> (u32, Picked<'d, F>, queue::Opened<'q>) {
        let queue::Receipt { row, opened, .. } = receipt;
        let note = row.note();
        if row.0.value <= 0 {
            return (note, Picked::Over(self.empty(row)), opened);
        }
        let id = row.0.id();
        let window = Window {
            first: self.at(id),
            front: 0,
            count: row.0.value.cast_unsigned(),
            id,
            field: marker::PhantomData,
        };
        let stays = row.0.flags & ring::raw::MORE != 0;
        (note, Picked::Came(Came { window, stays }), opened)
    }

    #[cold]
    fn empty(&mut self, row: rows::Row) -> Result<(), ring::Inbound> {
        use rows::Kind;
        if row.0.flags & ring::raw::MORE != 0 {
            use crate::queue::sealed::rows::stray;
            stray(&row.0)
        }
        if let Some(id) = row.0.buffer() {
            self.put(id);
        }
        Pick::reply(row).map(drop)
    }

    pub fn behind(&self, window: &mut Window<'d, F>, bytes: &[u8]) -> Result<(), queue::Full> {
        if window.front != 0 || bytes.len() > F::SIZE {
            return Err(queue::Full);
        }
        // SAFETY: the window owns the SIZE bytes before it, and no more are copied
        unsafe {
            window
                .first
                .sub(bytes.len())
                .copy_from_nonoverlapping(ptr::NonNull::from(bytes).cast(), bytes.len());
        }
        window.front = bytes.len() as u32;
        Ok(())
    }
}

impl<F> Window<'_, F> {
    const fn bytes(&self) -> ptr::NonNull<[u8]> {
        // SAFETY: `front` bytes lie before the window
        let bytes = unsafe { self.first.sub(self.front as usize) };
        ptr::NonNull::slice_from_raw_parts(bytes, (self.front + self.count) as usize)
    }
}

impl<F> AsRef<[u8]> for Window<'_, F> {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: this window alone owns the received bytes and those in front of them
        unsafe { self.bytes().as_ref() }
    }
}

impl<F> AsMut<[u8]> for Window<'_, F> {
    fn as_mut(&mut self) -> &mut [u8] {
        // SAFETY: this window alone owns the received bytes and those in front of them
        unsafe { self.bytes().as_mut() }
    }
}

const _: () = assert!(size_of::<Option<Window<'_, ()>>>() == 24);
