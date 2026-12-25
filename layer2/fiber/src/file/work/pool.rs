use crate::file;
use dope::timer;
use dope_manifold::desk::{self, disk};
use std::convert;

/// the pool behind a `Disk`
pub enum Pool {}

impl Pool {
    /// so much goes in one piece
    pub(crate) const PAGE: usize = 64 << 10;
    /// so many things at a time
    pub(crate) const JOBS: usize = 32;
}

impl desk::Pool for Pool {
    type Query = disk::Work;
    type Reply = disk::Reply;
    type Fault = file::Fault;
    type Pin = convert::Infallible;
    type Own = ();

    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = Self::PAGE as u32;
    const UP: usize = Self::PAGE;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(1), timer::Span::ms(1000));
    const WARM: bool = false;

    fn most(work: &disk::Work) -> u32 {
        work.most()
    }
}
