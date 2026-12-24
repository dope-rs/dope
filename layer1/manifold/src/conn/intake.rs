use crate::conn::seat::sealed;

/// the buffers of a connection: `Own` or `Pick`
pub trait Intake: sealed::Sealed {
    /// most connections
    const ROWS: u32;
}
