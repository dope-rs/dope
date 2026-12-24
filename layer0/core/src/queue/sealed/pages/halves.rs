use crate::queue::{
    self,
    sealed::{pages, rows},
};
use dope_sys::ring;
use o3::proof::region;
use std::{marker, ptr};

pub struct Side<'a, K, const WHOLE: bool>(ptr::NonNull<pages::Page<'a>>, marker::PhantomData<K>);

impl<'a, K> Side<'a, K, true> {
    pub(super) fn whole(page: &'a mut pages::Page<'_>) -> Self {
        Self(ptr::NonNull::from(page), marker::PhantomData)
    }
}

impl<K> Side<'_, K, false> {
    fn borrow(&mut self) -> Side<'_, K, false> {
        Side(self.0, marker::PhantomData)
    }
}

impl<'a, const WHOLE: bool> Side<'a, Send, WHOLE> {
    pub(super) fn input(self) -> pages::Input<'a> {
        let p = self.0.as_ptr();
        // SAFETY: the borrow owns `start` and the bytes up to `end`, or up to `cut` when the tail is apart
        unsafe {
            use std::slice::from_raw_parts_mut;
            let end = if WHOLE { (*p).end } else { (*p).cut };
            let start = &mut (*p).start;
            let first = (*p).bytes.as_ptr().add(*start as usize);
            pages::Input {
                bytes: from_raw_parts_mut(first, (end - *start) as usize),
                start,
            }
        }
    }
}

impl<'a, const WHOLE: bool> Side<'a, Recv, WHOLE> {
    pub(super) fn space(self) -> pages::Space<'a> {
        let p = self.0.as_ptr();
        // SAFETY: the borrow owns `end` and the bytes behind it; a front stays below cut <= end
        unsafe {
            pages::Space {
                place: (*p).bytes,
                size: (*p).size,
                end: &mut (*p).end,
            }
        }
    }
}

/// one half of a page while the kernel may hold the other: the filled front, or the free tail
pub struct Half<'d, F, K> {
    pub(super) side: Side<'d, K, false>,
    pub(super) field: marker::PhantomData<region::Sprout<'d, F>>,
}

/// what a half lends to its request, and what a completion moves
pub trait Part: rows::Kind<Reply = Result<u32, ring::Transfer>> {
    fn lend(half: Side<'_, Self, false>) -> Self::Args<'_>;
    fn moved(half: Side<'_, Self, false>, count: usize);
}

impl Part for Send {
    fn lend(half: Side<'_, Self, false>) -> &[u8] {
        half.input().rest()
    }

    fn moved(half: Side<'_, Self, false>, count: usize) {
        half.input().take(count);
    }
}

impl Part for Recv {
    fn lend(half: Side<'_, Self, false>) -> &mut [u8] {
        half.space().rest()
    }

    fn moved(half: Side<'_, Self, false>, count: usize) {
        half.space().land(count);
    }
}

/// sends what is in the page
pub enum Send {}

/// receives behind what is in the page
pub enum Recv {}

impl rows::Kind for Send {
    const OP: u8 = ring::raw::SEND;
    type Args<'a> = &'a [u8];
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, ring::Transfer>;

    fn entry(bytes: &[u8], slot: queue::Slot<'_>) -> ring::raw::Entry {
        use libc::MSG_NOSIGNAL;
        ring::raw::Entry {
            address: bytes.as_ptr().expose_provenance() as u64,
            length: bytes.len() as u32,
            options: MSG_NOSIGNAL.cast_unsigned(),
            ..slot.entry(Self::OP)
        }
    }

    #[inline]
    fn reply(row: rows::Row) -> Self::Reply {
        row.0.count().map_err(ring::Transfer::from)
    }
}

impl rows::Kind for Recv {
    const OP: u8 = ring::raw::RECV;
    type Args<'a> = &'a mut [u8];
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, ring::Transfer>;

    fn entry(bytes: &mut [u8], slot: queue::Slot<'_>) -> ring::raw::Entry {
        ring::raw::Entry {
            address: bytes.as_mut_ptr().expose_provenance() as u64,
            length: bytes.len() as u32,
            ..slot.entry(Self::OP)
        }
    }

    #[inline]
    fn reply(row: rows::Row) -> Self::Reply {
        row.0.count().map_err(ring::Transfer::from)
    }
}

impl<'d, F: queue::Own, K: Part> Half<'d, F, K> {
    pub fn submit<'q, C: queue::More>(
        self,
        slots: queue::Slots<'q, 'd, C>,
        to: K::To<'d>,
    ) -> (queue::Flight<K>, queue::Slots<'q, 'd, C::Less>) {
        use crate::queue::sealed::slots::Ask;
        let word = rows::word::<F>(K::OP, self.side.0.as_ptr().addr() as u64);
        let ask = Ask::<K>::new(K::lend(self.side), to);
        slots.push::<_, false>(ask, word)
    }
}

impl<'d, F: queue::Field, K: Part> Half<'d, F, K> {
    pub fn land<'q>(
        lane: &queue::Lane<'d, F, pages::Page<'d>>,
        receipt: queue::Receipt<'q, 'd, F, K>,
    ) -> (Self, K::Reply, queue::Opened<'q>) {
        let side = Side(lane.place(&receipt.row), marker::PhantomData);
        let field = marker::PhantomData;
        let mut half = Self { side, field };
        let went = K::reply(receipt.row);
        if let Ok(count) = went {
            K::moved(half.side.borrow(), count as usize);
        }
        (half, went, receipt.opened)
    }
}

impl<'d, F: queue::Field> Half<'d, F, Send> {
    pub fn cut(loan: queue::Loan<'d, F, pages::Page<'d>>) -> (Self, Half<'d, F, Recv>) {
        loan.row.cut = loan.row.end;
        let page = ptr::NonNull::from(loan.row);
        let field = loan.field;
        let side = Side(page, marker::PhantomData);
        let front = Self { side, field };
        let side = Side(page, marker::PhantomData);
        (front, Half { side, field })
    }

    pub fn join(
        self,
        tail: Half<'d, F, Recv>,
        lane: &queue::Lane<'d, F, pages::Page<'d>>,
    ) -> queue::Loan<'d, F, pages::Page<'d>> {
        if self.side.0 != tail.side.0 {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("page join"));
        }
        // SAFETY: both halves of this address are consumed, so the row of this lane is whole again
        let row = unsafe { lane.base().with_addr(self.side.0.addr()).as_mut() };
        row.cut = row.end;
        let field = self.field;
        queue::Loan { row, field }
    }
}

impl<'d, F> Half<'d, F, Send> {
    pub fn hide(self) -> Half<'d, (), Send> {
        Half {
            side: self.side,
            field: marker::PhantomData,
        }
    }

    pub fn input(&mut self) -> pages::Input<'_> {
        self.side.borrow().input()
    }

    pub fn get(&self) -> &[u8] {
        let p = self.side.0.as_ptr();
        // SAFETY: the shared front keeps initialized 0..cut fixed and the tail can write only from cut onward
        unsafe {
            use std::slice::from_raw_parts;
            from_raw_parts((*p).bytes.as_ptr(), (*p).cut as usize)
        }
    }
}

impl<F> Half<'_, F, Recv> {
    pub fn space(&mut self) -> pages::Space<'_> {
        self.side.borrow().space()
    }
}

impl<F, K> Half<'_, F, K> {
    pub fn owner(&self) -> u32 {
        // SAFETY: either half keeps the row live and neither can change owner until join consumes both
        unsafe { (*self.side.0.as_ptr()).owner }
    }
}

impl<'d> rows::Place<pages::Page<'d>> for Half<'d, (), Send> {
    fn addr(&self) -> usize {
        self.side.0.as_ptr().addr()
    }
}

const _: () = {
    use crate::queue::Tag;
    assert!(size_of::<Half<'_, Tag<0>, Send>>() == size_of::<usize>());
};
