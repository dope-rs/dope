use dope_manifold::{conn, io};
use std::{rc, task};

/// a file that has no name yet, and the one that it will have
pub(crate) struct Stage {
    goes: crate::file::Goes,
    home: rc::Rc<dope::file::File>,
    name: std::ffi::CString,
    /// whether it may take the place of another
    kind: dope_sys::file::Rename,
    /// what fills no page yet
    tail: conn::Kept,
}

impl Stage {
    pub(super) const fn new(
        goes: crate::file::Goes,
        home: rc::Rc<dope::file::File>,
        name: std::ffi::CString,
        kind: dope_sys::file::Rename,
    ) -> Self {
        Self {
            goes,
            home,
            name,
            kind,
            tail: conn::Kept::new(),
        }
    }

    /// all of it at once, straight from where it lies
    #[dope_gen::fiber(crate = crate)]
    pub(super) async fn fill(&mut self, bytes: &[u8]) -> Result<(), crate::file::Fault> {
        let crate::file::Goes { disk, own, .. } = &self.goes;
        let places = (0..).step_by(crate::file::Pool::PAGE);
        for (at, part) in places.zip(bytes.chunks(crate::file::Pool::PAGE)) {
            disk.write(own, at, part).await?;
        }
        Ok(())
    }

    pub(super) fn take(&mut self, bytes: &[u8], seen: &io::Seen<'_, '_>) {
        let size = bytes.len() as u32;
        let loan = seen.pass.purse.earn(seen.row, size, seen.now);
        self.tail.add(loan, bytes);
    }

    /// until no whole page is left
    pub(super) fn poll(
        &mut self,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<(), crate::file::Fault>> {
        loop {
            use std::{mem::take, task::ready};
            ready!(self.goes.poll(turn))?;
            let whole = self.tail.len() / crate::file::Pool::PAGE * crate::file::Pool::PAGE;
            if whole == 0 {
                return task::Poll::Ready(Ok(()));
            }
            let (mut bytes, loan) = take(&mut self.tail).into();
            let rest = bytes.split_off(whole);
            if !rest.is_empty() {
                self.take(&rest, turn.seen);
            }
            self.goes.start(bytes, loan);
        }
    }

    /// gives it its name once all of it is on the disk, and brings the name there too
    #[dope_gen::fiber(crate = crate)]
    pub(super) async fn publish(self) -> Result<(), crate::file::Fault> {
        use dope_manifold::desk::disk::Work;
        use dope_sys::file;
        let Self {
            mut goes,
            home,
            name,
            kind,
            tail,
        } = self;
        goes.send(None).await?;
        let (bytes, loan) = tail.into();
        goes.start(bytes, loan);
        goes.send(None).await?;
        let crate::file::Goes { disk, own, .. } = goes;
        disk.sync(&own, file::Sync::All).await?;
        let dir = home.clone();
        let link = Work::Link {
            file: own,
            dir,
            name,
            kind,
        };
        disk.act::<()>(link).await?;
        disk.sync(&home, file::Sync::All).await
    }
}
