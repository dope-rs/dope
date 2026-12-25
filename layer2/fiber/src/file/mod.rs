//! files by their names below a folder, and the streams of bytes that they are read and written by

use crate::ask;
use std::{ops, rc};

mod comes;
mod dir;
mod disk;
mod edit;
mod entry;
mod fault;
mod firm;
mod goes;
mod name;
pub mod pipe;
mod place;
mod sent;
mod stage;
mod tail;
pub mod wires;
mod work;

pub(crate) use comes::Comes;
pub use dir::Dir;
pub use disk::Disk;
pub use edit::Edit;
pub use entry::Entry;
pub use fault::Fault;
pub(crate) use goes::Goes;
pub use name::Name;
pub use sent::Sent;
pub(crate) use stage::Stage;
pub use tail::Tail;
pub(crate) use work::{Act, Given, Page, Pool, Text};

/// an open file, read at any place; a clone is the same open file
///
/// ```
/// use dope_fiber::file::{Dir, Fault};
///
/// /// the last kilobyte
/// #[dope_fiber::fiber]
/// async fn end(home: Dir) -> Result<Vec<u8>, Fault> {
///     let file = home.open("app.log").await?;
///     let from = file.facts()?.size.saturating_sub(1024);
///     Ok(file.read(from, 1024).await?.to_vec())
/// }
/// ```
#[derive(Clone)]
pub struct File {
    pub disk: Disk,
    pub own: rc::Rc<dope::file::File>,
}

impl File {
    /// up to `most` bytes, 64 KB at most, lent until the next `await`; fewer at the end, and none behind it
    pub fn read(&self, at: u64, most: u32) -> ask::Asked<ask::Ask<Pool, Page, ask::Any>> {
        self.disk.read(&self.own, at, most)
    }

    /// a part of it in its order
    pub fn come(&self, range: ops::Range<u64>) -> pipe::Come {
        Comes::part(self.disk, self.own.clone(), range).into()
    }

    /// what the system knows of it now, whatever its name is; without a wait
    pub fn facts(&self) -> Result<dope_sys::file::Facts, Fault> {
        Ok(self.own.facts()?)
    }
}
