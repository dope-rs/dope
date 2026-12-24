use crate::common;
use dope::timer;
use dope_manifold::desk::{self, disk};
use std::convert;

pub(crate) enum Pool {}

impl desk::Pool for Pool {
    type Query = disk::Work;
    type Reply = disk::Reply;
    type Pin = convert::Infallible;
    type Own = ();
    type Fault = common::Fault;
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 4096;
    const UP: usize = 4096;
    const WARM: bool = false;
    const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(10), timer::Span::ms(1000));

    fn most(work: &disk::Work) -> u32 {
        work.most()
    }
}
