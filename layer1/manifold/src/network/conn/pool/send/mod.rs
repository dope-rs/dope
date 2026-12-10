use crate::network::conn::setup::Native;
use crate::network::{
    conn::{
        Source,
        egress::{self, reserve::error},
        slot::{transmit, types},
    },
    wire::{self, send},
};
use dope_core::driver::receive::Target as _;
use dope_core::driver::route::Identity;
use send::Store as _;

#[must_use]
pub enum Rejected<B> {
    ConnectionUnavailable(egress::NonEmpty<B>),
    Egress(error::Capacity<B>),
}

pub(crate) mod done;
pub(crate) mod sealed;

fn wake<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec>(
    conn: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    origin: Option<Source>,
) {
    if origin == Some(Source::Terminal) {
        if !conn.send.view().len().is_zero() {
            conn.engine.receiver().activate();
        } else {
            transmit::finish_end(conn);
        }
    } else if conn.terminal.has_send() {
        conn.engine.receiver().activate();
    }
}
