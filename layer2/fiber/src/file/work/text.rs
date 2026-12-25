use crate::{ask, file};
use dope::queue;
use dope_manifold::desk::{self, disk};

/// a question that brings the bytes of one page at most
pub struct Text<B>(pub(in crate::file) B);

impl<B: AsRef<[u8]>, E: From<desk::Miss>> ask::Note<E> for Text<B> {
    fn note(&self, _: usize, sheet: &mut queue::Space<'_>) -> Result<Option<usize>, E> {
        let done = sheet.put(self.0.as_ref());
        done.map_err(|_full| desk::Miss::Long)?;
        Ok(None)
    }
}

impl<B: AsRef<[u8]>> ask::Shape<file::Pool> for Text<B> {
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
