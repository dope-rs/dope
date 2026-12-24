use crate::{ask, file};
use dope::queue;
use dope_manifold::desk::{self, disk};
use std::{ops, rc};

/// a part of a message that nobody has to hold while it is written
pub struct Whole {
    pub(super) bytes: rc::Rc<Vec<u8>>,
    pub(super) part: ops::Range<usize>,
}

impl<E: From<desk::Miss>> ask::Note<E> for Whole {
    fn note(&self, _: usize, sheet: &mut queue::Space<'_>) -> Result<Option<usize>, E> {
        let part = &self.bytes[self.part.clone()];
        sheet.put(part).map_err(|_full| desk::Miss::Long)?;
        Ok(None)
    }
}

impl<const JOBS: usize, const PAGE: usize> ask::Shape<file::Jobs<JOBS, PAGE>> for Whole {
    type Up = ask::Noted;
    type View<'l> = ();
    type Owned = ();
    type Error = file::Fault;

    fn view(_: disk::Reply, _: &[u8]) -> Result<(), file::Fault> {
        Ok(())
    }

    fn to_owned((): ()) -> Result<(), file::Fault> {
        Ok(())
    }
}
