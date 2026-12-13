use crate::memory::Receive;

pub trait Sealed {}

impl Sealed for () {}

impl Sealed for Receive {}
