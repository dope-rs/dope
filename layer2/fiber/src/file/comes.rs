use crate::ask;
use std::{ops, rc, task};

/// the bytes of a descriptor in their order, page by page
pub(crate) struct Comes {
    disk: crate::file::Disk,
    own: rc::Rc<dope::file::File>,
    /// where the next page lies, if they have places
    at: Option<u64>,
    end: u64,
    /// a page that is under way: it is for whoever asks next
    late: Option<ask::Asked<ask::Ask<crate::file::Pool, crate::file::Page, ask::Any>>>,
}

impl Comes {
    /// what comes next, as long as there is anything
    pub(super) const fn new(disk: crate::file::Disk, own: rc::Rc<dope::file::File>) -> Self {
        Self {
            disk,
            own,
            at: None,
            end: u64::MAX,
            late: None,
        }
    }

    /// what lies between two places
    pub(super) const fn part(
        disk: crate::file::Disk,
        own: rc::Rc<dope::file::File>,
        range: ops::Range<u64>,
    ) -> Self {
        Self {
            disk,
            own,
            at: Some(range.start),
            end: range.end,
            late: None,
        }
    }

    /// the next page, `None` at the end
    pub(super) fn step(
        &mut self,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Option<ask::Seat<crate::file::Pool>>, crate::file::Fault>> {
        use crate::ask::part::Try as _;
        use dope_sys::ring::raw::NOWHERE;
        use std::{pin::Pin, task::ready};
        let at = self.at.unwrap_or(NOWHERE);
        let left = self.at.map_or(u64::MAX, |at| self.end.saturating_sub(at));
        if left == 0 {
            return task::Poll::Ready(Ok(None));
        }
        let Self {
            disk, own, late, ..
        } = self;
        let most = left.min(u32::MAX.into()) as u32;
        let read = late.get_or_insert_with(|| disk.read(own, at, most));
        let seat = ready!(Pin::new(read).step(turn));
        *late = None;
        let seat = seat?;
        let count = seat.count(turn);
        if let Some(at) = &mut self.at {
            *at += count as u64;
        }
        task::Poll::Ready(Ok((count != 0).then_some(seat)))
    }
}
