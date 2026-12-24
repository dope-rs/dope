use crate::file;
use dope::timer;
use dope_manifold::desk::{self, disk};
use std::{convert, num};

/// the pool of a disk: `JOBS` at a time, up to `PAGE` bytes each
pub enum Jobs<const JOBS: usize, const PAGE: usize> {}

impl<const JOBS: usize, const PAGE: usize> Jobs<JOBS, PAGE> {
    pub(super) const ROWS: num::NonZeroU32 = {
        assert!(JOBS != 0 && PAGE != 0, "a disk does something at a time");
        num::NonZeroU32::MIN.saturating_add(JOBS as u32 - 1)
    };
}

impl<const JOBS: usize, const PAGE: usize> desk::Pool for Jobs<JOBS, PAGE> {
    type Query = disk::Work;
    type Reply = disk::Reply;
    type Fault = file::Fault;
    type Pin = convert::Infallible;
    type Own = ();

    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = PAGE as u32;
    const UP: usize = PAGE;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1), timer::Span::ms(1000));
    const WARM: bool = false;

    fn most(work: &disk::Work) -> u32 {
        work.most()
    }
}
