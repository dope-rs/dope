use crate::queue::{
    self,
    sealed::{pages::table, rows},
};
use dope_sys::{kernel, ring};

/// pages of which the kernel picks one per datagram
pub struct Pool<'d, F, const N: usize> {
    pub lane: queue::Lane<'d, F, queue::Page<'d>>,
    table: table::Table<'d, N>,
    left: u16,
}

impl<'d, F: queue::Field, const N: usize> Pool<'d, F, N> {
    pub fn open<K: ring::raw::Kernel>(
        lane: queue::Lane<'d, F, queue::Page<'d>>,
        ring: &mut queue::Ring<'d, K>,
    ) -> Result<Self, kernel::Error> {
        if lane.count > 1 << u16::BITS {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("pool of {} pages", lane.count));
        }
        Ok(Self {
            lane,
            table: table::Table::open(ring, F::ID)?,
            left: N as u16,
        })
    }

    pub const fn given(&self) -> usize {
        N - self.left as usize
    }

    #[must_use]
    pub fn give(
        &mut self,
        mut page: queue::Loan<'d, F, queue::Page<'d>>,
        base: usize,
    ) -> Option<queue::Loan<'d, F, queue::Page<'d>>> {
        let Some(left) = self.left.checked_sub(1) else {
            return Some(page);
        };
        self.left = left;
        page.restart(base);
        self.put(page);
        None
    }

    pub fn listen<'q, C: queue::More>(
        &self,
        slots: queue::Slots<'q, 'd, C>,
        slot: queue::Slot<'d>,
        note: u32,
    ) -> (queue::Flight<queue::Inbox>, queue::Slots<'q, 'd, C::Less>) {
        use crate::queue::sealed::{rows::Kind, slots::Ask};
        let word = rows::word::<F>(queue::Inbox::OP, note.into());
        slots.push::<queue::Inbox, false>(Ask::new(F::ID, slot), word)
    }

    pub fn land<'q>(
        &mut self,
        receipt: queue::Receipt<'q, 'd, F, queue::Inbox>,
    ) -> (queue::Step<'d, F>, queue::Opened<'q>) {
        use crate::queue::{Packet, sealed::rows::stray};
        use dope_sys::ring::raw::MORE;
        let queue::Receipt { row, opened, .. } = receipt;
        let (told, note) = (row.0, row.note());
        let packet = self
            .take(row)
            .map(|page| page.map(|page| Packet::read(note, page)));
        let step = match packet {
            packet if told.flags & MORE == 0 => queue::Step::Last(note, packet),
            Ok(Some(packet)) => queue::Step::More(packet),
            _ => stray(&told),
        };
        (step, opened)
    }

    fn put(&mut self, page: queue::Loan<'d, F, queue::Page<'d>>) {
        let id = self.lane.index(&page) as u16;
        let bytes = page.row.leave();
        // SAFETY: leave marks the consumed page OUT and yields its exclusive initialized tail
        self.table.put(unsafe { &mut *bytes }, id);
        self.table.lay_all();
        self.table.publish();
    }

    #[inline]
    fn take(
        &mut self,
        row: rows::Row,
    ) -> Result<Option<queue::Loan<'d, F, queue::Page<'d>>>, ring::Inbound> {
        use rows::Kind;
        use std::marker::PhantomData;
        let buffer = row.0.buffer();
        let count = queue::Inbox::reply(row);
        let Some(id) = buffer else {
            count?;
            return Ok(None);
        };
        let page = self.lane.at(id.into()).as_ptr();
        // SAFETY: this pool gave the row out, and OUT says that the kernel still had it
        let row = unsafe {
            use crate::queue::sealed::pages::OUT;
            if (*page).cut != OUT {
                use crate::queue::sealed::pages::ungiven;
                ungiven();
            }
            (*page).cut = (*page).end;
            &mut *page
        };
        let mut page = queue::Loan {
            row,
            field: PhantomData,
        };
        let Ok(count @ 1..) = count else {
            self.put(page);
            count?;
            return Ok(None);
        };
        self.left += 1;
        page.space().land(count as usize);
        Ok(Some(page))
    }
}
