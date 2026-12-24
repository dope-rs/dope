/// what the fiber has given up since the last turn
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Told {
    /// it reads no more
    pub stop: bool,
    /// what it has said is not whole, and has no end
    pub reset: bool,
}
