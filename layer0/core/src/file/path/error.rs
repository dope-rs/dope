/// why this is not a relative path
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Empty,
    Parent {
        offset: usize,
    },
    Dot {
        length: usize,
    },
    Part {
        offset: usize,
        length: usize,
        limit: usize,
    },
    Nul {
        position: usize,
    },
    /// a character that is not allowed
    Letter {
        offset: usize,
    },
    /// a name that begins with a dot
    Hidden {
        offset: usize,
    },
}
