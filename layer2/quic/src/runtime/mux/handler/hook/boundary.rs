use crate::runtime::mux::handler::hook::set;

pub trait Boundary {}

impl Boundary for set::On {}
impl Boundary for set::Off {}
