use crate::ask;
use std::{ops, pin, rc, task};

type Read<const JOBS: usize, const PAGE: usize> =
    ask::Ask<crate::file::Jobs<JOBS, PAGE>, crate::file::Bytes, ask::Any>;

/// a range of a file on its way to the output
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Copying<const JOBS: usize, const PAGE: usize> {
    disk: ask::Handle<crate::file::Jobs<JOBS, PAGE>>,
    file: rc::Rc<dope::file::File>,
    range: ops::Range<u64>,
    start: u64,
    read: Option<Read<JOBS, PAGE>>,
    /// bytes that did not fit, and how many of them are sent
    rest: (Vec<u8>, usize),
}

impl<const JOBS: usize, const PAGE: usize> Copying<JOBS, PAGE> {
    pub(super) const fn new(
        disk: ask::Handle<crate::file::Jobs<JOBS, PAGE>>,
        file: rc::Rc<dope::file::File>,
        range: ops::Range<u64>,
    ) -> Self {
        Self {
            disk,
            file,
            start: range.start,
            range,
            read: None,
            rest: (Vec::new(), 0),
        }
    }
}

impl<const JOBS: usize, const PAGE: usize> crate::Op for Copying<JOBS, PAGE> {
    type Output = Result<u64, crate::file::Fault>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let this = self.get_mut();
        let range = &mut this.range;
        let (rest, from) = &mut this.rest;
        loop {
            use dope_manifold::{desk::disk::Work, io::Why};
            if let Some(read) = &mut this.read {
                use crate::{Loan, ask::part::Try};
                use std::task::ready;
                let page = ready!(pin::Pin::new(read).look(turn, Loan::HERE))?;
                if page.is_empty() {
                    return task::Poll::Ready(Ok(range.start - this.start));
                }
                range.start += page.len() as u64;
                let out = turn.io.space.pour(page).unwrap_or(0);
                rest.clear();
                rest.extend(&page[out..]);
                *from = 0;
                this.read = None;
            }
            while *from != rest.len() {
                match turn.io.space.pour(&rest[*from..]) {
                    Ok(count) => *from += count,
                    Err(stall) => {
                        turn.io.stall(stall);
                        return task::Poll::Pending;
                    }
                }
            }
            if range.is_empty() {
                return task::Poll::Ready(Ok(range.start - this.start));
            }
            if let Err(stall) = turn.io.space.fits(1)
                && stall.why() == Why::Never
                && !turn.io.space.is_sent()
            {
                use dope_manifold::desk::Miss;
                return task::Poll::Ready(Err(Miss::Long.into()));
            }
            let work = Work::Read {
                file: this.file.clone(),
                offset: range.start,
                most: (range.end - range.start).min(PAGE as u64) as u32,
            };
            this.read = Some(Read::new(this.disk, work, crate::file::Bytes, ask::Any));
        }
    }
}
