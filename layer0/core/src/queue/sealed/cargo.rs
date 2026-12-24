use crate::queue::{
    self,
    sealed::{groups::vector, rows},
};
use dope_sys::{kernel, ring};

/// a send of several pieces
pub enum Haul {}

impl rows::Kind for Haul {
    const OP: u8 = rows::Row::TWIN | ring::raw::SENDMSG;
    type Args<'a> = &'a libc::msghdr;
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, ring::Transfer>;

    fn entry(head: Self::Args<'_>, slot: queue::Slot<'_>) -> ring::raw::Entry {
        use libc::{MSG_EOR, MSG_NOSIGNAL};
        ring::raw::Entry {
            address: (&raw const *head).expose_provenance() as u64,
            length: 1,
            options: (MSG_EOR | MSG_NOSIGNAL).cast_unsigned(),
            ..slot.entry(ring::raw::SENDMSG)
        }
    }

    #[inline]
    fn reply(row: rows::Row) -> Self::Reply {
        row.0.count().map_err(ring::Transfer::from)
    }
}

/// a page and a body that go out in one send
pub struct Cargo<'d, F, B> {
    front: Option<queue::Half<'d, F, queue::Send>>,
    body: Option<B>,
    done: usize,
    vector: vector::Vector<2>,
    /// the longest send of it
    pub most: usize,
}

impl<'d, F: queue::Field, B: AsRef<[u8]>> Cargo<'d, F, B> {
    pub const BLANK: Self = Self {
        front: None,
        body: None,
        done: 0,
        vector: vector::Vector::BLANK,
        most: usize::MAX,
    };

    pub const fn is_blank(&self) -> bool {
        self.front.is_none() && self.body.is_none()
    }

    pub fn put(&mut self, front: Option<queue::Half<'d, F, queue::Send>>, body: B) {
        if !self.is_blank() {
            kernel::raw::Native::invalid(format_args!("busy cargo"));
        }
        (self.front, self.body, self.done) = (front, Some(body), 0);
        self.most = usize::MAX;
    }

    pub fn land(&mut self, count: u32) -> (Option<queue::Half<'d, F, queue::Send>>, Option<B>) {
        let mut count = count as usize;
        if count > self.vector.bytes {
            kernel::raw::Native::invalid(format_args!("excess haul"));
        }
        let front = self.front.take_if(|front| {
            let mut input = front.input();
            let head = count.min(input.get_mut().len());
            input.take(head);
            count -= head;
            input.get_mut().is_empty()
        });
        self.done += count;
        let body = match &self.body {
            Some(body) if self.front.is_none() && body.as_ref().len() == self.done => {
                self.body.take()
            }
            _ => None,
        };
        (front, body)
    }

    pub fn pop(&mut self) -> (Option<queue::Half<'d, F, queue::Send>>, Option<B>) {
        (self.front.take(), self.body.take())
    }
}

impl<F: queue::Own, B: AsRef<[u8]>> rows::Lend<Haul> for Cargo<'_, F, B> {
    fn lend(&mut self) -> &libc::msghdr {
        let Some(body) = &self.body else {
            kernel::raw::Native::invalid(format_args!("empty cargo"));
        };
        let Some(rest) = body.as_ref().get(self.done..) else {
            kernel::raw::Native::invalid(format_args!("cargo progress {}", self.done));
        };
        let head = self
            .front
            .as_mut()
            .map(|front| -> *const [u8] { front.input().get_mut() });
        let front = head.map_or(0, <*const [u8]>::len);
        let rest = &rest[..rest.len().min(self.most.saturating_sub(front))];
        self.vector.bytes = front + rest.len();
        self.vector.fill(head.into_iter().chain([&raw const *rest]))
    }
}
