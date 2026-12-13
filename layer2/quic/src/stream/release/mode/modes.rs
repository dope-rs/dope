use o3::buffer::hold::evidence;

pub trait Supported {}

impl Supported for evidence::Off {}
impl Supported for evidence::On {}
