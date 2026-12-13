use dope_core::{
    driver::{route, schedule::clock},
    io::socket::option,
};
use o3::{base::time::Positive, depot::queue::indexed::lanes::entry};

#[must_use = "a one-shot request must be submitted or recovered"]
pub struct Request<'a, 'd, A, P, B, W: Copy, R: Copy> {
    pub address: &'a P,
    pub options: &'a option::Set,
    pub authority: A,
    pub offer: entry::raw::Offer<'a, B, W, R, { route::SLOT_MASK as u32 }>,
    pub connect_deadline: clock::Deadline<'d>,
    pub send_window: Positive,
}
