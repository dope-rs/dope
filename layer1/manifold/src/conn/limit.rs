use crate::io;

/// admits connections, and says how much memory is left
pub trait Limit {
    type Permit;

    /// free memory in bytes, `None` if unknown; when it is short, waiting connections are reset
    fn left(&mut self) -> Option<u64> {
        use dope::limit::Memory;
        Memory::left()
    }

    /// `None` refuses the connection; the permit is dropped when it ends
    fn come(&mut self, from: &io::Origin) -> Option<Self::Permit>;
}

impl Limit for () {
    type Permit = ();

    fn come(&mut self, _: &io::Origin) -> Option<Self::Permit> {
        Some(())
    }
}
