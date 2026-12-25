use crate::ask::{self, part};
use dope_manifold::conn;
use std::{ops, rc, task};

type Write = ask::Asked<ask::Ask<crate::file::Pool, crate::file::Text<Part>, ask::Any>>;

/// a message that nobody has to hold while it is written
struct Whole {
    bytes: Vec<u8>,
    /// who has paid for them, if anybody was asked to
    _loan: Option<conn::Loan>,
}

/// a page of it
struct Part {
    of: rc::Rc<Whole>,
    part: ops::Range<usize>,
}

impl AsRef<[u8]> for Part {
    fn as_ref(&self) -> &[u8] {
        &self.of.bytes[self.part.clone()]
    }
}

/// one message at a time on its way to a descriptor, page by page, behind all that went before
pub(crate) struct Goes {
    pub(super) disk: crate::file::Disk,
    pub(super) own: rc::Rc<dope::file::File>,
    /// where the next page goes, if they have places
    at: Option<u64>,
    /// what is not with the disk yet
    rest: Option<Part>,
    write: Option<part::Values<Write>>,
    /// what was lost once is not whole again
    pub(super) lost: Option<crate::file::Fault>,
}

impl Goes {
    pub(super) const fn new(
        disk: crate::file::Disk,
        own: rc::Rc<dope::file::File>,
        at: Option<u64>,
    ) -> Self {
        Self {
            disk,
            own,
            at,
            rest: None,
            write: None,
            lost: None,
        }
    }

    /// the next message; the one before has to be out
    pub(super) fn start(&mut self, bytes: Vec<u8>, loan: Option<conn::Loan>) {
        let part = 0..bytes.len();
        let of = rc::Rc::new(Whole { bytes, _loan: loan });
        self.rest = Some(Part { of, part });
    }

    /// until all of it is out
    pub(super) fn poll(
        &mut self,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<(), crate::file::Fault>> {
        loop {
            if let Some(write) = &mut self.write {
                use crate::Op as _;
                use std::{pin::Pin, task::ready};
                let done = ready!(Pin::new(write).poll(turn));
                self.write = None;
                self.lost = self.lost.or(done.err());
            }
            if let Some(fault) = self.lost {
                self.rest = None;
                return task::Poll::Ready(Err(fault));
            }
            let Some(Part { of, part }) = self.rest.take() else {
                return task::Poll::Ready(Ok(()));
            };
            let end = part.end.min(part.start + crate::file::Pool::PAGE);
            if end != part.end {
                let (of, part) = (of.clone(), end..part.end);
                self.rest = Some(Part { of, part });
            }
            let count = end - part.start;
            if count != 0 {
                use dope_sys::ring::raw::NOWHERE;
                let (at, part) = (self.at.unwrap_or(NOWHERE), part.start..end);
                self.write = Some(self.disk.write(&self.own, at, Part { of, part }));
            }
            if let Some(at) = &mut self.at {
                *at += count as u64;
            }
        }
    }

    /// until all of it is out, and then the next one too
    pub(super) const fn send(&mut self, bytes: Option<Vec<u8>>) -> crate::file::Sent<'_> {
        crate::file::Sent { goes: self, bytes }
    }
}
