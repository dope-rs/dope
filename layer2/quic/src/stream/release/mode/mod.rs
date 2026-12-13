use o3::buffer::hold::{self, evidence};

mod modes;

/// Evidence projection supported by stream-owner retirement.
pub trait Mode:
    modes::Supported + evidence::Mode<Projection: AsMut<[hold::Charge]> + Into<hold::Charge>>
{
}

impl Mode for evidence::Off {}
impl Mode for evidence::On {}
