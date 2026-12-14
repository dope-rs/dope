use crate::table::token::{Frame, Tune, host};
/// Classified kernel identity before binding it to its owning domain.
pub enum Decoded<C: host::Context> {
    Close(C::Returned),
    Framework(Frame<C>),
    Flight(C::Key),
    CancelFlight(C::Key),
    CancelTuning(Tune<C::Slot>),
    Invalid,
}
