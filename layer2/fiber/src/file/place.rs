use dope_manifold::desk::disk;
use std::rc;

/// a name, and the folder that it lies in
pub(super) struct Place {
    disk: crate::file::Disk,
    pub(super) home: rc::Rc<dope::file::File>,
    pub(super) name: std::ffi::CString,
}

impl Place {
    /// opens the folders on the way, below which nothing leads out
    #[dope_gen::fiber(crate = crate)]
    pub(super) async fn find(
        dir: &crate::file::Dir,
        name: impl crate::file::Name,
    ) -> Result<Self, crate::file::Fault> {
        let (home, name) = name.name()?.split();
        let home = match home {
            None => dir.own.clone(),
            Some(home) => {
                dir.disk
                    .open(&dir.own, home, dope::file::How::DIR.beneath())
                    .await?
            }
        };
        Ok(Self {
            disk: dir.disk,
            home,
            name: name.into(),
        })
    }

    /// a file for more than reading, made if it is not there
    #[dope_gen::fiber(crate = crate)]
    pub(super) async fn open(&self, flags: i32) -> Result<crate::file::File, crate::file::Fault> {
        use dope_sys::file::{CREATE, NONBLOCK};
        let how = dope::file::How::new(flags | CREATE | NONBLOCK, 0o600);
        let work = disk::Work::Open {
            dir: self.home.clone(),
            name: Some(self.name.clone()),
            how: how.beneath(),
        };
        let own: dope::file::File = self.disk.act(work).await?;
        Ok(crate::file::File {
            disk: self.disk,
            own: own.into(),
        })
    }

    #[dope_gen::fiber(crate = crate)]
    pub(super) async fn facts(&self) -> Result<dope_sys::file::Facts, crate::file::Fault> {
        let (dir, name) = (self.home.clone(), self.name.clone());
        self.disk.act(disk::Work::Facts { dir, name }).await
    }

    /// a file for this name, which has none yet
    #[dope_gen::fiber(crate = crate)]
    pub(super) async fn stage(
        self,
        kind: dope_sys::file::Rename,
    ) -> Result<crate::file::Stage, crate::file::Fault> {
        use crate::file::Goes;
        let work = disk::Work::Open {
            dir: self.home.clone(),
            name: None,
            how: dope::file::How::stage(0o600),
        };
        let own: dope::file::File = self.disk.act(work).await?;
        if kind == dope_sys::file::Rename::Replace {
            use dope_sys::file::{Kind, Open};
            match self.facts().await {
                Ok(old) if old.kind == Kind::File => own.mode(old.mode)?,
                Ok(_) | Err(crate::file::Fault::File(Open::Missing(_))) => {}
                Err(fault) => return Err(fault),
            }
        }
        let goes = Goes::new(self.disk, own.into(), Some(0));
        Ok(crate::file::Stage::new(goes, self.home, self.name, kind))
    }
}
