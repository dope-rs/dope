#[doc(hidden)]
pub mod brand;
pub mod embedded;
pub mod endpoint;
pub mod mux;
mod raw;
pub mod receive;
pub mod routing;

struct Gso<'a> {
    batch: dope::core::io::datagram::GsoBatch<'a>,
    tail: *mut u8,
    participants: u8,
    slot: mux::output::Reservation<'a>,
}
