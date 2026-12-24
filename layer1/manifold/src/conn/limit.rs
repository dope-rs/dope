use crate::io;

/// admits connections
pub trait Limit {
    type Permit;

    /// `None` refuses the connection; the permit is dropped when it ends
    fn come(&mut self, from: &io::Origin) -> Option<Self::Permit>;
}

impl Limit for () {
    type Permit = ();

    fn come(&mut self, _: &io::Origin) -> Option<Self::Permit> {
        Some(())
    }
}
