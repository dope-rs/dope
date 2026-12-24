//! Linux io_uring, CPU affinity, file watches and watchdog timers

mod sealed;

pub use sealed::{
    absent::Absent,
    engine::Engine,
    host::Host,
    polled::{Look, Polled, Sleep, Thread},
    watch::Watch,
    watchdog::Watchdog,
};
