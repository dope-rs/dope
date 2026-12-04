use crate::link::egress::data::position::Saved;

pub trait Sealed {}

impl Sealed for () {}
impl Sealed for Saved {}
