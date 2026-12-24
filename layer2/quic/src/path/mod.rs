mod flight;
mod pace;
mod seen;
mod trip;
mod width;

pub(crate) use flight::Flight;
pub(crate) use pace::Pace;
pub(crate) use seen::Seen;
pub(crate) use trip::Trip;
pub(crate) use width::Width;

/// a packet in flight
#[derive(Debug)]
pub(crate) struct Sent<T> {
    pub(crate) number: u64,
    /// nanoseconds
    pub(crate) at: u64,
    pub(crate) size: u16,
    pub(crate) fresh: bool,
    pub(crate) item: T,
}

/// why congestion control holds a packet back
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Wait {
    Window,
    /// nanoseconds
    Until(u64),
}
