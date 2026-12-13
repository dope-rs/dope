pub trait Sealed {}

impl Sealed for () {}
impl<H> Sealed for super::Borrowed<'_, H> {}
