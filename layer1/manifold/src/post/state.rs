use crate::{conn, post, worker};
use dope::queue;
use dope_sys::kernel;
use std::{collections, mem};

pub(super) enum Place<'d, N> {
    Free(post::Leaf<'d, N>),
    /// with the courier
    Open,
    /// being sent, and still `Held`
    Away,
    /// being sent, free afterwards
    Gone,
    /// `Held`, and not being sent
    Home(post::Leaf<'d, N>),
}

pub(super) struct Blanks<'d, N> {
    pub(super) rows: Vec<Place<'d, N>>,
    bits: Vec<u64>,
    first: usize,
    pub(super) base: usize,
    pub(super) left: u32,
}

pub(super) struct Queue<'d, N> {
    pub(super) free: Vec<post::Send<'d, N>>,
    pub(super) list: collections::VecDeque<(u32, post::Send<'d, N>)>,
    /// the last group for each hash of peer and flow, counted from `first`
    near: [u8; 64],
    pub(super) first: usize,
    pub(super) rights: usize,
    /// one packet for each send, since the device refused a group
    pub(super) single: bool,
    pub(super) blocked: bool,
}

pub(super) struct State<'d, N> {
    pub(super) inbox: collections::VecDeque<post::Letter<'d, N>>,
    pub(super) landed: bool,
    pub(super) home: Vec<post::Leaf<'d, N>>,
    pub(super) blanks: Blanks<'d, N>,
    pub(super) queue: Queue<'d, N>,
    pub(super) write: Option<post::Letter<'d, N>>,
}

impl<'d, N> Blanks<'d, N> {
    pub(super) fn new(base: usize, rows: Vec<Place<'d, N>>) -> Self {
        let mut bits = vec![u64::MAX; rows.len().div_ceil(64)];
        if let Some(last) = bits.last_mut() {
            *last >>= (64 - rows.len() % 64) % 64;
        }
        Self {
            left: rows.len() as u32,
            rows,
            bits,
            first: 0,
            base,
        }
    }

    pub(super) fn put(&mut self, at: usize, page: post::Leaf<'d, N>) {
        self.rows[at] = Place::Free(page);
        let word = at / 64;
        self.bits[word] |= 1 << (at % 64);
        self.first = self.first.min(word);
        self.left += 1;
    }

    pub(super) fn take(&mut self) -> Option<post::Leaf<'d, N>> {
        while let Some(bits) = self.bits.get_mut(self.first) {
            if *bits == 0 {
                self.first += 1;
                continue;
            }
            let at = self.first * 64 + bits.trailing_zeros() as usize;
            *bits &= *bits - 1;
            self.left -= 1;
            let Place::Free(mut page) = mem::replace(&mut self.rows[at], Place::Open) else {
                kernel::raw::Native::invalid(format_args!("blank {at}"))
            };
            page.restart(0);
            return Some(page);
        }
        None
    }

    pub(super) fn drop(&mut self, post::Held(at): post::Held) {
        let at = at as usize;
        if let Place::Home(page) = mem::replace(&mut self.rows[at], Place::Gone) {
            self.put(at, page);
        }
    }
}

impl<'d, N: worker::Nat> Queue<'d, N> {
    pub(super) fn new(free: Vec<post::Send<'d, N>>) -> Self {
        Self {
            list: collections::VecDeque::with_capacity(free.len()),
            free,
            near: [0; 64],
            first: 0,
            rights: 0,
            single: false,
            blocked: false,
        }
    }

    pub(super) fn put(&mut self, way: &post::Way, mut page: post::Leaf<'d, N>) {
        if !self.single {
            let len = self.list.len();
            if len > self.first
                && let Some((flow, group)) = self.list.back_mut()
                && *flow == way.flow
            {
                let Some(left) = group.push(&way.to, page) else {
                    return;
                };
                page = left;
            }
            let bytes = way.to.as_addr().as_bytes();
            let [a, b, c, d] = way.flow.to_ne_bytes();
            let hash = usize::from((bytes[3] ^ bytes[7] ^ bytes[2] ^ a ^ b ^ c ^ d) & 63);
            let near = self.first + usize::from(self.near[hash]);
            if let Some(last) = len.checked_sub(1)
                && near < last
            {
                let (flow, group) = &mut self.list[near];
                if *flow == way.flow {
                    let Some(left) = group.push(&way.to, page) else {
                        return;
                    };
                    page = left;
                }
            }
            self.near[hash] = (len - self.first) as u8;
        }
        let Some(mut group) = self.free.pop() else {
            kernel::raw::Native::invalid(format_args!("missing send right"))
        };
        if group.push(&way.to, page).is_some() {
            kernel::raw::Native::invalid(format_args!("new group"))
        }
        self.list.push_back((way.flow, group));
    }
}

impl<'d, N: worker::Nat> State<'d, N> {
    pub(super) fn flush(&mut self, lane: &queue::Lane<'d, conn::Gate<N>, queue::Page<'d>>) {
        if let Some((to, page)) = self.write.take() {
            let at = lane.index(&page) as usize - self.blanks.base;
            if page.rest().is_empty() {
                self.blanks.put(at, page);
            } else {
                self.blanks.rows[at] = Place::Gone;
                self.queue.put(&post::Way { to, flow: 0 }, page);
            }
        }
    }
}
