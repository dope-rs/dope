use dope::limit;

pub mod alloc;
mod beside;
mod book;
mod brotli;
mod clock;
mod dice;
mod files;
pub mod http;
pub mod http2;
pub mod http3;
mod live;
pub mod play;
mod site;
mod spent;
mod told;
pub mod ws;

pub use beside::{
    child::Child,
    relay::{Relay, cut::Cut},
    server::Server,
};
pub use book::{Book, fate::Fate};
pub use brotli::Brotli;
pub use clock::Clock;
pub use dice::Dice;
pub use files::{cert::Cert, dir::Dir};
pub use live::Live;
pub use site::{Site, ear::Ear, stock::Stock, turn::Turn};
pub use spent::{resident::Resident, ticks::Ticks};
pub use told::Told;

/// a seat for each row, however many there are
pub const HOUSE: limit::House = limit::House {
    rows: u32::MAX,
    seats: u32::MAX,
    size: u64::MAX,
    most: u64::MAX,
    row: 0,
    seat: 0,
};
