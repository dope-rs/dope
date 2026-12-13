use crate::executor;

mod app;

pub trait Sealed {}

impl Sealed for () {}
impl Sealed for executor::raw::Flat {}
