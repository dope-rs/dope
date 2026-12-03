use crate::executor;

pub trait Sealed {}

impl Sealed for () {}
impl Sealed for executor::raw::Flat {}
