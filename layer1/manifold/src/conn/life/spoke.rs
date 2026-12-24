/// when a row last answered, and where it stands in the line
#[derive(Clone, Copy, Default, PartialEq)]
pub(crate) struct Spoke {
    /// the pass of its last answer
    pub(crate) word: u32,
    /// its latest entry in the line; all others are void
    pub(crate) entry: u32,
}
