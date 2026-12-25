use std::{cell, rc};

/// an open file that may be new, so that its name has to come to the disk like its bytes
pub(super) struct Firm {
    file: crate::file::File,
    /// its folder, until its name is there
    home: cell::RefCell<Option<rc::Rc<dope::file::File>>>,
}

impl Firm {
    pub(super) const fn new(file: crate::file::File, home: rc::Rc<dope::file::File>) -> Self {
        Self {
            file,
            home: cell::RefCell::new(Some(home)),
        }
    }

    #[dope_gen::fiber(crate = crate)]
    pub(super) async fn sync(&self) -> Result<(), crate::file::Fault> {
        use dope_sys::file;
        let crate::file::File { disk, own } = &self.file;
        disk.sync(own, file::Sync::Data).await?;
        let home = self.home.borrow().clone();
        if let Some(home) = home {
            disk.sync(&home, file::Sync::All).await?;
            self.home.take();
        }
        Ok(())
    }
}
