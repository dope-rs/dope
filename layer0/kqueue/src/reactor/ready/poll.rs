use std::{os::fd, time};

use o3::mem::{Lease, quota};

use crate::{
    reactor::ready::{self, delivery::Event},
    table,
};
use dope_sys::{
    Errno,
    io::reactor::{self, ready::Failure},
};

pub trait Poll<S: table::Slots>: Sized + fd::AsFd {
    type Failure: Failure<Index = S::Index, Missing = S::Missing>;
    type Files: table::Files<S>;
    type Storage;
    type Event<'a>: Event;
    type Events<'a>: Iterator<Item = Self::Event<'a>>;

    fn try_new() -> Result<Self, reactor::Create>;
    fn storage() -> Self::Storage;
    fn next_lane(&mut self) -> usize;
    fn revoke(&mut self, files: &mut Self::Files) -> Result<(), ready::Failures<Self::Failure>>;
    fn is_failed(&self) -> bool;
    fn check(&self) -> Result<(), Self::Failure>;
    fn fail(&mut self, error: Self::Failure) -> Self::Failure;
    fn wait<'a, Tag>(
        &mut self,
        files: &mut Self::Files,
        events: &'a mut Self::Storage,
        limit: usize,
        timeout: Option<time::Duration>,
        changes: &mut Lease<quota::Return<'_, Tag, usize>>,
    ) -> Result<Self::Events<'a>, Self::Failure>;
    fn arm_shutdown(&self, fd: impl fd::AsRawFd, data: S::Data) -> Result<(), Errno>;
}
