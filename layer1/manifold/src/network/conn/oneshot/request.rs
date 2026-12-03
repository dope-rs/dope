use dope_core::{driver::schedule::clock, io::socket::option};
use o3::base::time::Positive;

#[must_use = "a one-shot request must be submitted or recovered"]
pub struct Request<'d, A, P, B> {
    pub address: P,
    pub options: option::Set,
    pub authority: A,
    pub payload: B,
    pub connect_deadline: clock::Deadline<'d>,
    pub send_window: Positive,
}
