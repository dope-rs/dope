use crate::{
    conn::{self, life},
    io,
};

/// the parts of a connection
pub trait Kind<'d>: Sized {
    type Protocol: io::Protocol<'d>;
    type Intake: conn::Intake;
    type Pace: io::Pace;
    type Door: life::Door<'d, Self::Protocol>;
    /// whether the next receive is submitted beside an answer, not after it; `Pick` always does
    const BESIDE: bool;
}
