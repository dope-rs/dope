use crate::file::{self, firm};

/// a file that is changed in its place, at any place
///
/// ```
/// use dope_fiber::file::{Dir, Fault};
///
/// /// one record of 64 bytes among many
/// #[dope_fiber::fiber]
/// async fn put(home: Dir, row: u64, text: [u8; 64]) -> Result<(), Fault> {
///     let table = home.edit("table").await?;
///     table.write(row * 64, text).await?;
///     table.sync().await
/// }
/// ```
pub struct Edit {
    pub file: file::File,
    firm: firm::Firm,
}

impl Edit {
    pub(super) const fn new(file: file::File, firm: firm::Firm) -> Self {
        Self { file, firm }
    }

    /// whoever reads there meanwhile may see a part of it
    #[dope_gen::fiber(crate = crate)]
    pub async fn write(&self, at: u64, bytes: impl AsRef<[u8]>) -> Result<(), file::Fault> {
        use crate::file::Pool;
        let file::File { disk, own } = &self.file;
        let places = (at..).step_by(Pool::PAGE);
        for (at, part) in places.zip(bytes.as_ref().chunks(Pool::PAGE)) {
            disk.write(own, at, part).await?;
        }
        Ok(())
    }

    /// what is written by now survives the end of the system
    #[dope_gen::fiber(crate = crate)]
    pub async fn sync(&self) -> Result<(), file::Fault> {
        self.firm.sync().await
    }
}
