use dope_sys::io::reactor::event::kind;

use crate::{
    Errno,
    driver::{self, retained::flight},
    io::event::Entry,
    io::{fd::handles::Descriptor, socket::pending},
};

pub enum Query<'d> {
    Ready(Descriptor<'d>, Option<u32>),
    Pending(pending::Owner<'d, kind::Tuning>),
}

impl<'d> Query<'d> {
    pub fn complete(
        owner: pending::Owner<'d, kind::Tuning>,
        done: &Entry<'d, kind::Tuning, Result<u32, Errno>>,
    ) -> super::Completion<'d, kind::Tuning, Result<Option<u32>, Errno>> {
        let (fd, result) = owner.complete(done)?;
        Ok((fd, result.map(Self::uid)))
    }

    fn uid(value: u32) -> Option<u32> {
        (value != u32::MAX).then_some(value)
    }
}

impl<'d> From<((Descriptor<'d>, driver::Invariant<'d>), u32)> for Query<'d> {
    fn from(((fd, _), value): ((Descriptor<'d>, driver::Invariant<'d>), u32)) -> Self {
        Self::Ready(fd, Self::uid(value))
    }
}

impl<'d>
    From<(
        (Descriptor<'d>, driver::Invariant<'d>),
        flight::Flight<'d, kind::Tuning>,
    )> for Query<'d>
{
    fn from(
        ((fd, _), flight): (
            (Descriptor<'d>, driver::Invariant<'d>),
            flight::Flight<'d, kind::Tuning>,
        ),
    ) -> Self {
        Self::Pending(pending::Owner::new(fd, flight))
    }
}
