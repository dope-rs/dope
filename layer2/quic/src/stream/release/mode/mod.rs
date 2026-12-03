use o3::buffer::hold::{self, evidence};

pub(crate) mod raw;

/// Evidence projection supported by stream-owner retirement.
pub trait Mode: raw::Dispatch<Projection: AsMut<[hold::Charge]> + Into<hold::Charge>> {}

impl Mode for evidence::Off {}
impl Mode for evidence::On {}
