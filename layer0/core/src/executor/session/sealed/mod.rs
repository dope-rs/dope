pub(super) mod mode;

pub trait Sealed {}

impl<const OBSERVE: bool> Sealed for mode::Mode<OBSERVE> {}
