use crate::driver::schedule::ready::{self, wake::stream};

pub trait Sealed {}

impl Sealed for ready::Handle<'_> {}
impl Sealed for stream::Target<'_> {}
