use crate::fiber::{self, board, mux};
use dope_manifold::post;
use std::{os::fd, rc};

/// datagrams that land at once
pub(super) const LANDS: usize = 256;

/// an endpoint before it lies in the ring, and before it knows the log of its program
pub struct Door<'d, I: fiber::Terms, O: fiber::Terms, const S: usize, const ROWS: u32> {
    pub(super) point: mux::Point<'d, I, O, (), S, ROWS>,
    pub(super) file: fd::OwnedFd,
    pub(super) board: rc::Rc<board::Board>,
    pub(super) rooms: &'d mut Option<post::Rooms<LANDS>>,
}
