use crate::queue::{self, sealed::rows};
use dope_sys::{
    ring,
    socket::{addr, msg},
};
use o3::{proof, store};
use std::num;

pub(super) mod vector;

/// sends all pages of a group at once
pub enum Packets {}

impl Packets {
    pub const PARTS: usize = 64;
    pub const MOST: u32 = 65_000;
}

impl rows::Kind for Packets {
    const OP: u8 = ring::raw::SENDMSG;
    type Args<'a> = &'a libc::msghdr;
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, ring::Packet>;

    fn entry(head: Self::Args<'_>, slot: queue::Slot<'_>) -> ring::raw::Entry {
        use crate::queue::Haul;
        Haul::entry(head, slot)
    }

    fn reply(row: rows::Row) -> Self::Reply {
        row.0.count().map_err(ring::Packet::from)
    }
}

/// pages for one address, sent at once
pub struct Group<'d, F> {
    pages: store::vector::Borne<
        queue::Loan<'d, F, queue::Page<'d>>,
        u8,
        { Packets::PARTS },
        store::vector::Dropped,
    >,
    to: Option<addr::Internet>,
    width: Option<num::NonZeroU16>,
    vector: vector::Vector<{ Packets::PARTS }>,
    segment: msg::Segment,
}

impl<'d, F: queue::Field> Group<'d, F> {
    pub const BLANK: Self = Self {
        pages: proof::Primal::BLANK,
        to: None,
        width: None,
        vector: vector::Vector::BLANK,
        segment: msg::Segment::BLANK,
    };

    pub fn push(
        &mut self,
        to: &addr::Internet,
        page: queue::Loan<'d, F, queue::Page<'d>>,
    ) -> Option<queue::Loan<'d, F, queue::Page<'d>>> {
        let count = self.pages.count().get();
        let Ok(place) = self.pages.vacant() else {
            return Some(page);
        };
        let len = page.span().len();
        let bytes = self.vector.bytes + len;
        if let Some(peer) = &self.to {
            let Some(width) = self.width else {
                return Some(page);
            };
            let width = usize::from(width.get());
            let even = self.vector.bytes == usize::from(count) * width;
            if !even || len == 0 || len > width || bytes > Packets::MOST as usize || peer != to {
                return Some(page);
            }
        } else {
            self.to = Some(*to);
            self.width = if len < Packets::MOST as usize {
                num::NonZeroU16::new(len as u16)
            } else {
                None
            };
        }
        place.insert(page);
        self.vector.bytes = bytes;
        None
    }

    pub fn pop(&mut self) -> Option<queue::Loan<'d, F, queue::Page<'d>>> {
        let page = self.pages.last().ok()?.take();
        self.vector.bytes -= page.span().len();
        if self.pages.count() == 0 {
            self.to = None;
        }
        Some(page)
    }
}

impl<F: queue::Field> rows::Lend<Packets> for Group<'_, F> {
    fn lend(&mut self) -> &libc::msghdr {
        let Some(to) = &self.to else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("empty group"));
        };
        let pages = self.pages.as_ref();
        let head = self.vector.fill(pages.iter().map(|page| page.span()));
        let (name, len) = to.as_addr().parts();
        head.msg_name = name.cast_mut().cast();
        head.msg_namelen = len;
        if let Some(width) = self.width
            && pages.len() > 1
        {
            self.segment = msg::Segment::new(width);
            head.msg_control = (&raw mut self.segment).cast();
            head.msg_controllen = size_of::<msg::Segment>() as _;
        } else {
            use std::ptr::null_mut;
            head.msg_control = null_mut();
            head.msg_controllen = 0;
        }
        head
    }
}
