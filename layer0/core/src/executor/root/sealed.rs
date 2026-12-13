use crate::executor::{self, session, signal};

pub trait Sealed {}

impl<'d, D: executor::raw::Layout<'d>, Report, Q> Sealed
    for session::App<'_, '_, 'd, D, Report, Q>
{
}
impl<'d, D: executor::raw::Layout<'d>, Report, Q> Sealed
    for signal::App<'_, '_, '_, 'd, D, Report, Q>
{
}
