use o3::data::line;
use std::ops;

/// the memory of a page
pub(crate) enum Bytes<'d> {
    Own(Box<[u8]>),
    /// a page of the disk, swapped with that of a job
    Lent(&'d mut [u8]),
}

impl Default for Bytes<'_> {
    fn default() -> Self {
        Self::Own(Box::default())
    }
}

impl ops::Deref for Bytes<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Own(bytes) => bytes,
            Self::Lent(bytes) => bytes,
        }
    }
}

impl ops::DerefMut for Bytes<'_> {
    fn deref_mut(&mut self) -> &mut [u8] {
        match self {
            Self::Own(bytes) => bytes,
            Self::Lent(bytes) => bytes,
        }
    }
}

/// a page, and the count of questions with bytes in it
#[derive(Default)]
pub(crate) struct Leaf<'d> {
    pub(crate) bytes: Bytes<'d>,
    pub(crate) live: u32,
}

/// full pages, each kept until its last question is taken
pub(crate) struct Pile<'d> {
    pub(crate) full: line::Rows<Leaf<'d>, 1>,
    /// rows without a page
    gaps: line::Stack<Leaf<'d>, 0>,
    /// free pages
    pub(crate) spare: Vec<Bytes<'d>>,
    /// count of full pages
    pub(crate) held: u32,
    /// bytes allocated since the last report
    pub(crate) growth: u64,
}

impl<'d> Pile<'d> {
    pub(crate) const fn new() -> Self {
        Self {
            full: line::Rows::BLANK,
            gaps: line::Stack::BLANK,
            spare: Vec::new(),
            held: 0,
            growth: 0,
        }
    }

    /// a free page, or a new one
    pub(crate) fn blank(&mut self, size: usize) -> Bytes<'d> {
        self.spare.pop().unwrap_or_else(|| {
            self.growth += size as u64;
            Bytes::Own(vec![0; size].into_boxed_slice())
        })
    }

    pub(crate) fn put(&mut self, leaf: Leaf<'d>) -> line::Key<Leaf<'d>> {
        let Ok(room) = self.gaps.room(&mut self.full) else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("no number for one more page"))
        };
        room.push(leaf)
    }

    #[cold]
    pub(crate) fn leave(&mut self, at: line::Key<Leaf<'d>>) {
        let leaf = &mut self.full[at];
        leaf.live -= 1;
        if leaf.live == 0 {
            use std::mem::take;
            self.spare.push(take(&mut leaf.bytes));
            self.gaps.push(&mut self.full, at);
            self.held -= 1;
        }
    }
}
