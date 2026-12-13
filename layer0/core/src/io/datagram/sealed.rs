use dope_sys::io::socket::route::{Plan, count};

pub trait Sealed {}

impl Sealed for count::Count {}
impl Sealed for Plan {}
