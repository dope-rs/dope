mod flight;
pub(in crate::runtime) mod gate;
pub(in crate::runtime) mod quantum;

pub use flight::Flight;

pub(in crate::runtime) enum Flush {
    Idle,
    More,
    Backpressure,
    Waiting,
}
